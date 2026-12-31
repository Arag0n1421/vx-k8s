// Package cowstats parses exact JSONL output produced by Virtax v0.1.19's
// virtax-module-look utility (worker/kernel/src/bin/virtax-module-look.rs) and
// computes host Copy-on-Write (CoW) memory deduplication summaries.
package cowstats

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultBinaryPath is the default path to virtax-module-look on an x86-64
	// Linux 6.17+ (GCC-built kernel) Virtax worker node.
	DefaultBinaryPath = "/usr/bin/virtax-module-look"

	maxCommandOutputBytes = 32 << 20 // 32 MiB cap for very large worker fleets
	maxCommandStderrBytes = 8 << 10  // 8 KiB
)

// ErrNotAvailable indicates virtax-module-look cannot run on the current host.
var ErrNotAvailable = errors.New("cowstats: virtax-module-look is not available on this host")

// Held matches the exact JSON output of `virtax-module-look held`:
//
//	{"abi":2,"in_memory":9035776,"put_away":0,"room":0,"layers":2,"regions":0}
type Held struct {
	ABI      *uint32 `json:"abi"`
	InMemory uint64  `json:"in_memory"`
	PutAway  uint64  `json:"put_away"`
	Room     uint64  `json:"room"`
	Layers   uint64  `json:"layers"`
	Regions  uint64  `json:"regions"`
}

// RegionEntry matches an element of `regions` in `virtax-module-look regions`.
// Held and Away are the region's own layer pages in memory / put away (in bytes).
type RegionEntry struct {
	Region  string  `json:"region"`
	Own     string  `json:"own"`
	Memory  *string `json:"memory"`
	Machine *string `json:"machine"`
	Size    uint64  `json:"size"`
	Held    uint64  `json:"held"`
	Away    uint64  `json:"away"`
	Taken   bool    `json:"taken"`
	Mapped  bool    `json:"mapped"`
}

// MachineTotals matches a value in `machines` of `virtax-module-look regions`.
type MachineTotals struct {
	Size uint64 `json:"size"`
	Held uint64 `json:"held"`
	Away uint64 `json:"away"`
}

// RegionsReport matches the exact JSON output of `virtax-module-look regions`.
type RegionsReport struct {
	Regions  []RegionEntry            `json:"regions"`
	Machines map[string]MachineTotals `json:"machines"`
}

// HoldEntry matches one line of `virtax-module-look holds LAYER...`:
//
//	{"layer":"mch_a.1","held":true,"runs":2,"bytes":12288}
//	{"layer":"mch_a.1","held":false}
type HoldEntry struct {
	Layer string  `json:"layer"`
	Held  bool    `json:"held"`
	Runs  *uint64 `json:"runs,omitempty"`
	Bytes *uint64 `json:"bytes,omitempty"`
}

// Snapshot collects any combination of parsed virtax-module-look records.
type Snapshot struct {
	Held    *Held
	Regions *RegionsReport
	Holds   []HoldEntry
}

// MachineSummary captures per-machine memory stats from a RegionsReport.
type MachineSummary struct {
	Machine           string
	LogicalVRAMBytes  uint64
	PrivateDirtyBytes uint64
	PutAwayBytes      uint64
	RegionCount       int
}

// Summary reports host-level CoW RAM deduplication figures computed from a
// Snapshot.
type Summary struct {
	ABI                 *uint32
	MachineCount        int
	RegionCount         int
	LayerCount          uint64
	LogicalVRAMBytes    uint64
	PrivateDirtyBytes   uint64
	SharedCoWBytes      uint64
	UniquePhysicalBytes uint64
	PutAwayBytes        uint64
	RoomBytes           uint64
	DedupRatio          float64
	Machines            map[string]MachineSummary
}

func decodeStrict(line []byte, dst any) error {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return errors.New("cowstats: empty JSON line")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("cowstats: unexpected trailing tokens after JSON object")
	}
	return nil
}

// ParseHeld parses one JSON line produced by `virtax-module-look held`.
func ParseHeld(line []byte) (Held, error) {
	var raw struct {
		ABI      *uint32 `json:"abi"`
		InMemory *uint64 `json:"in_memory"`
		PutAway  *uint64 `json:"put_away"`
		Room     *uint64 `json:"room"`
		Layers   *uint64 `json:"layers"`
		Regions  *uint64 `json:"regions"`
	}
	if err := decodeStrict(line, &raw); err != nil {
		return Held{}, fmt.Errorf("parse held line: %w", err)
	}
	if raw.InMemory == nil || raw.PutAway == nil || raw.Room == nil || raw.Layers == nil || raw.Regions == nil {
		return Held{}, errors.New("parse held line: missing required field(s)")
	}
	return Held{
		ABI:      raw.ABI,
		InMemory: *raw.InMemory,
		PutAway:  *raw.PutAway,
		Room:     *raw.Room,
		Layers:   *raw.Layers,
		Regions:  *raw.Regions,
	}, nil
}

// ParseRegions parses one JSON line produced by `virtax-module-look regions`.
func ParseRegions(line []byte) (RegionsReport, error) {
	var raw struct {
		Regions  []RegionEntry            `json:"regions"`
		Machines map[string]MachineTotals `json:"machines"`
	}
	if err := decodeStrict(line, &raw); err != nil {
		return RegionsReport{}, fmt.Errorf("parse regions line: %w", err)
	}
	if raw.Regions == nil || raw.Machines == nil {
		return RegionsReport{}, errors.New("parse regions line: missing required regions or machines field")
	}
	return RegionsReport{
		Regions:  raw.Regions,
		Machines: raw.Machines,
	}, nil
}

// ParseHold parses one JSON line produced by `virtax-module-look holds LAYER...`.
func ParseHold(line []byte) (HoldEntry, error) {
	var raw struct {
		Layer *string `json:"layer"`
		Held  *bool   `json:"held"`
		Runs  *uint64 `json:"runs"`
		Bytes *uint64 `json:"bytes"`
	}
	if err := decodeStrict(line, &raw); err != nil {
		return HoldEntry{}, fmt.Errorf("parse holds line: %w", err)
	}
	if raw.Layer == nil || *raw.Layer == "" || raw.Held == nil {
		return HoldEntry{}, errors.New("parse holds line: missing required layer or held field")
	}
	if *raw.Held && (raw.Runs == nil || raw.Bytes == nil) {
		return HoldEntry{}, fmt.Errorf("parse holds line for %q: held=true requires runs and bytes", *raw.Layer)
	}
	return HoldEntry{
		Layer: *raw.Layer,
		Held:  *raw.Held,
		Runs:  raw.Runs,
		Bytes: raw.Bytes,
	}, nil
}

var jsonlReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, 64*1024)
	},
}

var (
	keyRegions  = []byte(`"regions"`)
	keyMachines = []byte(`"machines"`)
	keyLayer    = []byte(`"layer"`)
	keyInMemory = []byte(`"in_memory"`)
)

// ParseJSONL streams virtax-module-look JSONL output lines of arbitrary length
// (no 64 KiB bufio.Scanner token cap) and classifies held, regions, and holds
// records into a Snapshot.
func ParseJSONL(r io.Reader) (*Snapshot, error) {
	if r == nil {
		return nil, errors.New("cowstats: reader is nil")
	}
	br := jsonlReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		jsonlReaderPool.Put(br)
	}()
	snap := &Snapshot{}
	lineNum := 0
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			lineNum++
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				// Fast key-sniff dispatch avoids unmarshaling every JSONL line
				// twice; the selected parser still enforces DisallowUnknownFields
				// and trailing-token rejection.
				switch {
				case bytes.Contains(trimmed, keyRegions) && bytes.Contains(trimmed, keyMachines):
					rep, rErr := ParseRegions(trimmed)
					if rErr != nil {
						return nil, fmt.Errorf("cowstats: line %d: %w", lineNum, rErr)
					}
					snap.Regions = &rep
				case bytes.Contains(trimmed, keyLayer):
					h, hErr := ParseHold(trimmed)
					if hErr != nil {
						return nil, fmt.Errorf("cowstats: line %d: %w", lineNum, hErr)
					}
					snap.Holds = append(snap.Holds, h)
				case bytes.Contains(trimmed, keyInMemory):
					h, hErr := ParseHeld(trimmed)
					if hErr != nil {
						return nil, fmt.Errorf("cowstats: line %d: %w", lineNum, hErr)
					}
					snap.Held = &h
				default:
					var probe map[string]json.RawMessage
					if pErr := json.Unmarshal(trimmed, &probe); pErr != nil {
						return nil, fmt.Errorf("cowstats: line %d invalid JSON: %w", lineNum, pErr)
					}
					return nil, fmt.Errorf("cowstats: line %d unrecognized virtax-module-look record", lineNum)
				}
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("cowstats: read stream: %w", err)
		}
	}
	return snap, nil
}

// ComputeSummary calculates logical VRAM, private dirty bytes, shared CoW
// bytes, unique physical RAM, put-away bytes, dedup ratio, and per-machine
// breakdowns from a Snapshot.
func ComputeSummary(snap *Snapshot) Summary {
	if snap == nil {
		return Summary{Machines: make(map[string]MachineSummary)}
	}

	machineCap := 0
	if snap.Regions != nil {
		machineCap = len(snap.Regions.Machines)
		if machineCap == 0 {
			machineCap = len(snap.Regions.Regions)
		}
	}
	s := Summary{
		Machines: make(map[string]MachineSummary, machineCap),
	}

	// Only allocate/populate ownLayers when Held is absent and we fall back to
	// filtering non-own HoldEntry records.
	var ownLayers map[string]struct{}
	if snap.Held == nil && snap.Regions != nil && len(snap.Holds) > 0 {
		ownLayers = make(map[string]struct{}, len(snap.Regions.Regions))
	}
	if snap.Regions != nil {
		s.RegionCount = len(snap.Regions.Regions)
		for i := range snap.Regions.Regions {
			r := &snap.Regions.Regions[i]
			s.LogicalVRAMBytes = satAdd(s.LogicalVRAMBytes, r.Size)
			s.PrivateDirtyBytes = satAdd(s.PrivateDirtyBytes, r.Held)
			s.PutAwayBytes = satAdd(s.PutAwayBytes, r.Away)
			if ownLayers != nil && r.Own != "" {
				ownLayers[r.Own] = struct{}{}
			}
			if r.Machine != nil && *r.Machine != "" {
				mid := *r.Machine
				ms := s.Machines[mid]
				ms.Machine = mid
				ms.LogicalVRAMBytes = satAdd(ms.LogicalVRAMBytes, r.Size)
				ms.PrivateDirtyBytes = satAdd(ms.PrivateDirtyBytes, r.Held)
				ms.PutAwayBytes = satAdd(ms.PutAwayBytes, r.Away)
				ms.RegionCount++
				s.Machines[mid] = ms
			}
		}
		s.MachineCount = len(s.Machines)
	}

	if snap.Held != nil {
		s.ABI = snap.Held.ABI
		s.LayerCount = snap.Held.Layers
		s.RoomBytes = snap.Held.Room
		s.PutAwayBytes = snap.Held.PutAway
		s.UniquePhysicalBytes = snap.Held.InMemory
		if snap.Regions != nil {
			if snap.Held.InMemory > s.PrivateDirtyBytes {
				s.SharedCoWBytes = snap.Held.InMemory - s.PrivateDirtyBytes
			}
		} else {
			s.SharedCoWBytes = 0
		}
	} else {
		// Without a `held` total, approximate shared bytes strictly from non-own
		// layer entries reported by `holds` to avoid double counting own layers.
		for _, h := range snap.Holds {
			if !h.Held || h.Bytes == nil {
				continue
			}
			if _, isOwn := ownLayers[h.Layer]; isOwn {
				continue
			}
			s.SharedCoWBytes = satAdd(s.SharedCoWBytes, *h.Bytes)
		}
		s.UniquePhysicalBytes = satAdd(s.PrivateDirtyBytes, s.SharedCoWBytes)
	}

	if s.LogicalVRAMBytes > 0 {
		denom := s.UniquePhysicalBytes
		if denom == 0 {
			denom = 1
		}
		s.DedupRatio = float64(s.LogicalVRAMBytes) / float64(denom)
	}
	return s
}

func satAdd(a, b uint64) uint64 {
	if a > ^uint64(0)-b {
		return ^uint64(0)
	}
	return a + b
}

// Runner invokes virtax-module-look on a live x86-64 Linux 6.17+ (GCC-built
// kernel) Virtax worker node and returns ErrNotAvailable on non-Linux hosts or
// when the binary is absent.
type Runner struct {
	BinaryPath string
}

// NewRunner validates and returns a Runner. If binaryPath is empty,
// DefaultBinaryPath is used.
func NewRunner(binaryPath string) (*Runner, error) {
	if strings.TrimSpace(binaryPath) == "" {
		binaryPath = DefaultBinaryPath
	}
	if err := validateBinaryPath(binaryPath); err != nil {
		return nil, err
	}
	return &Runner{BinaryPath: filepath.Clean(binaryPath)}, nil
}

// Held invokes `virtax-module-look held`.
func (r *Runner) Held(ctx context.Context) (Held, error) {
	out, err := r.run(ctx, "held")
	if err != nil {
		return Held{}, err
	}
	return ParseHeld(out)
}

// Regions invokes `virtax-module-look regions`.
func (r *Runner) Regions(ctx context.Context) (RegionsReport, error) {
	out, err := r.run(ctx, "regions")
	if err != nil {
		return RegionsReport{}, err
	}
	return ParseRegions(out)
}

// Holds invokes `virtax-module-look holds LAYER...`.
func (r *Runner) Holds(ctx context.Context, layers ...string) ([]HoldEntry, error) {
	if len(layers) == 0 {
		return nil, errors.New("cowstats: at least one memory layer name is required")
	}
	args := make([]string, 0, len(layers)+1)
	args = append(args, "holds")
	for _, l := range layers {
		if l == "" || strings.ContainsAny(l, " \t\r\n/\\\x00") || strings.Contains(l, "..") {
			return nil, fmt.Errorf("cowstats: invalid layer name %q", l)
		}
		args = append(args, l)
	}
	out, err := r.run(ctx, args...)
	if err != nil {
		return nil, err
	}
	snap, err := ParseJSONL(bytes.NewReader(out))
	if err != nil {
		return nil, err
	}
	return snap.Holds, nil
}

// Collect runs `held` and `regions` (and optional `holds`) and computes Summary.
func (r *Runner) Collect(ctx context.Context, layers ...string) (Summary, error) {
	held, err := r.Held(ctx)
	if err != nil {
		return Summary{}, err
	}
	regions, err := r.Regions(ctx)
	if err != nil {
		return Summary{}, err
	}
	snap := &Snapshot{
		Held:    &held,
		Regions: &regions,
	}
	if len(layers) > 0 {
		holds, hErr := r.Holds(ctx, layers...)
		if hErr != nil {
			return Summary{}, hErr
		}
		snap.Holds = holds
	}
	return ComputeSummary(snap), nil
}

func (r *Runner) run(ctx context.Context, args ...string) ([]byte, error) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		return nil, ErrNotAvailable
	}
	info, err := os.Lstat(r.BinaryPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotAvailable
		}
		return nil, fmt.Errorf("cowstats: stat %q: %w", r.BinaryPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode()&0o002 != 0 || info.Mode()&0o111 == 0 {
		return nil, fmt.Errorf("cowstats: refusing unsafe binary %q (mode %s)", r.BinaryPath, info.Mode())
	}

	cmd := exec.CommandContext(ctx, r.BinaryPath, args...)
	cmd.Env = []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
	cmd.WaitDelay = 250 * time.Millisecond
	var stdout boundedBytes
	var stderr boundedBytes
	stdout.limit = maxCommandOutputBytes
	stderr.limit = maxCommandStderrBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return nil, fmt.Errorf("cowstats: virtax-module-look %v failed: %w: %s", args, err, msg)
		}
		return nil, fmt.Errorf("cowstats: virtax-module-look %v failed: %w", args, err)
	}
	if stdout.overflow {
		return nil, fmt.Errorf("cowstats: virtax-module-look output exceeded %d bytes", maxCommandOutputBytes)
	}
	return stdout.buf, nil
}

const forbiddenBinaryChars = ";|&$`()<>'\"\\*?[]{}!~\r\n\t "

func validateBinaryPath(raw string) error {
	if strings.ContainsAny(raw, forbiddenBinaryChars) || strings.Contains(raw, "..") {
		return fmt.Errorf("cowstats: binary path %q contains forbidden characters", raw)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return fmt.Errorf("cowstats: binary path %q contains control characters", raw)
		}
	}
	if !filepath.IsAbs(raw) || filepath.Clean(raw) != raw {
		return fmt.Errorf("cowstats: binary path %q must be clean and absolute", raw)
	}
	return nil
}

type boundedBytes struct {
	buf      []byte
	limit    int
	overflow bool
}

func (b *boundedBytes) Write(p []byte) (int, error) {
	rem := b.limit - len(b.buf)
	if rem > 0 {
		n := len(p)
		if n > rem {
			n = rem
			b.overflow = true
		}
		b.buf = append(b.buf, p[:n]...)
	} else {
		b.overflow = true
	}
	return len(p), nil
}

func (b *boundedBytes) String() string {
	return string(b.buf)
}
