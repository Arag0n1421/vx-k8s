package cowstats

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
)

func TestParseExactVirtaxModuleLookFixtures(t *testing.T) {
	// Verbatim unit test fixtures from boxd-sh/virtax v0.1.19
	// worker/kernel/src/bin/virtax-module-look.rs.
	heldLine := `{"abi":2,"in_memory":9035776,"put_away":0,"room":0,"layers":2,"regions":0}`
	h, err := ParseHeld([]byte(heldLine))
	if err != nil {
		t.Fatalf("ParseHeld failed: %v", err)
	}
	if h.ABI == nil || *h.ABI != 2 || h.InMemory != 9035776 || h.PutAway != 0 || h.Room != 0 || h.Layers != 2 || h.Regions != 0 {
		t.Fatalf("unexpected Held: %+v", h)
	}

	// Null ABI (ABI 1).
	hNull, err := ParseHeld([]byte(`{"abi":null,"in_memory":0,"put_away":4096,"room":1048576,"layers":0,"regions":0}`))
	if err != nil {
		t.Fatalf("ParseHeld null abi failed: %v", err)
	}
	if hNull.ABI != nil || hNull.PutAway != 4096 || hNull.Room != 1048576 {
		t.Fatalf("unexpected Held(null abi): %+v", hNull)
	}

	// holds held=true and held=false.
	heTrue, err := ParseHold([]byte(`{"layer":"mch_a.1","held":true,"runs":2,"bytes":12288}`))
	if err != nil {
		t.Fatalf("ParseHold(true) failed: %v", err)
	}
	if heTrue.Layer != "mch_a.1" || !heTrue.Held || heTrue.Runs == nil || *heTrue.Runs != 2 || heTrue.Bytes == nil || *heTrue.Bytes != 12288 {
		t.Fatalf("unexpected HoldEntry(true): %+v", heTrue)
	}

	heFalse, err := ParseHold([]byte(`{"layer":"mch_a.1","held":false}`))
	if err != nil {
		t.Fatalf("ParseHold(false) failed: %v", err)
	}
	if heFalse.Layer != "mch_a.1" || heFalse.Held || heFalse.Runs != nil || heFalse.Bytes != nil {
		t.Fatalf("unexpected HoldEntry(false): %+v", heFalse)
	}
}

func TestParseJSONLAndComputeCoWDedupSummary(t *testing.T) {
	const GiB uint64 = 1 << 30
	const MiB uint64 = 1 << 20

	// 10 cloned 1 GiB workers sharing a 500 MiB warm-Point parent layer,
	// with 10 MiB private dirty RAM and 4 MiB put away per machine, plus 1 orphan region.
	var regionItems []string
	var machineItems []string
	for i := 0; i < 10; i++ {
		mid := fmt.Sprintf("mch_%02d", i)
		regionItems = append(regionItems, fmt.Sprintf(
			`{"region":"reg_%02d","own":"%s.1","memory":"virtax-%s","machine":"%s","size":%d,"held":%d,"away":%d,"taken":true,"mapped":true}`,
			i, mid, mid, mid, GiB, 10*MiB, 4*MiB,
		))
		machineItems = append(machineItems, fmt.Sprintf(
			`"%s":{"size":%d,"held":%d,"away":%d}`,
			mid, GiB, 10*MiB, 4*MiB,
		))
	}
	// Orphan region with null memory/machine (e.g. unattached scratch region).
	regionItems = append(regionItems, fmt.Sprintf(
		`{"region":"reg_orphan","own":"orphan_tmp.0","memory":null,"machine":null,"size":0,"held":%d,"away":0,"taken":false,"mapped":false}`,
		0,
	))

	totalInMem := 500*MiB + 10*10*MiB // 500 MiB shared + 100 MiB private dirty = 600 MiB
	totalAway := 10 * 4 * MiB
	stream := strings.Join([]string{
		fmt.Sprintf(`{"abi":2,"in_memory":%d,"put_away":%d,"room":%d,"layers":11,"regions":11}`, totalInMem, totalAway, 64*GiB),
		fmt.Sprintf(`{"regions":[%s],"machines":{%s}}`, strings.Join(regionItems, ","), strings.Join(machineItems, ",")),
		fmt.Sprintf(`{"layer":"pt_base.0","held":true,"runs":1,"bytes":%d}`, 500*MiB),
		`{"layer":"mch_missing.9","held":false}`,
	}, "\n") + "\n"

	snap, err := ParseJSONL(strings.NewReader(stream))
	if err != nil {
		t.Fatalf("ParseJSONL failed: %v", err)
	}
	sum := ComputeSummary(snap)
	if sum.MachineCount != 10 || sum.RegionCount != 11 || sum.LayerCount != 11 {
		t.Fatalf("unexpected counts: %+v", sum)
	}
	if sum.LogicalVRAMBytes != 10*GiB {
		t.Fatalf("LogicalVRAMBytes = %d, want %d", sum.LogicalVRAMBytes, 10*GiB)
	}
	if sum.PrivateDirtyBytes != 100*MiB {
		t.Fatalf("PrivateDirtyBytes = %d, want %d", sum.PrivateDirtyBytes, 100*MiB)
	}
	if sum.SharedCoWBytes != 500*MiB {
		t.Fatalf("SharedCoWBytes = %d, want %d", sum.SharedCoWBytes, 500*MiB)
	}
	if sum.UniquePhysicalBytes != 600*MiB {
		t.Fatalf("UniquePhysicalBytes = %d, want %d", sum.UniquePhysicalBytes, 600*MiB)
	}
	if sum.PutAwayBytes != totalAway {
		t.Fatalf("PutAwayBytes = %d, want %d", sum.PutAwayBytes, totalAway)
	}
	wantRatio := float64(10*GiB) / float64(600*MiB)
	if math.Abs(sum.DedupRatio-wantRatio) > 1e-6 {
		t.Fatalf("DedupRatio = %.6f, want %.6f", sum.DedupRatio, wantRatio)
	}
	if m0 := sum.Machines["mch_00"]; m0.LogicalVRAMBytes != GiB || m0.PrivateDirtyBytes != 10*MiB || m0.PutAwayBytes != 4*MiB || m0.RegionCount != 1 {
		t.Fatalf("unexpected machine mch_00 summary: %+v", m0)
	}

	// Verify regions-only + holds fallback avoids double-counting own layers.
	noHeld := &Snapshot{
		Regions: snap.Regions,
		Holds: []HoldEntry{
			{Layer: "pt_base.0", Held: true, Runs: ptrU64(1), Bytes: ptrU64(500 * MiB)},
			{Layer: "mch_00.1", Held: true, Runs: ptrU64(2), Bytes: ptrU64(10 * MiB)}, // own layer -> must NOT double-count
		},
	}
	sumFallback := ComputeSummary(noHeld)
	if sumFallback.SharedCoWBytes != 500*MiB || sumFallback.UniquePhysicalBytes != 600*MiB {
		t.Fatalf("fallback shared/unique mismatch: %+v", sumFallback)
	}
}

func TestParseJSONLLargeSingleLineOver64KiB(t *testing.T) {
	// 800 regions produces >120 KiB on a single line, proving no 64 KiB Scanner cap.
	var regs []string
	var machs []string
	for i := 0; i < 800; i++ {
		mid := fmt.Sprintf("mch_%04d", i)
		regs = append(regs, fmt.Sprintf(
			`{"region":"reg_%04d","own":"%s.1","memory":"virtax-%s","machine":"%s","size":1073741824,"held":4096,"away":0,"taken":true,"mapped":true}`,
			i, mid, mid, mid,
		))
		machs = append(machs, fmt.Sprintf(`"%s":{"size":1073741824,"held":4096,"away":0}`, mid))
	}
	line := fmt.Sprintf(`{"regions":[%s],"machines":{%s}}`+"\n", strings.Join(regs, ","), strings.Join(machs, ","))
	if len(line) <= 64*1024 {
		t.Fatalf("expected test fixture > 64 KiB, got %d bytes", len(line))
	}
	snap, err := ParseJSONL(strings.NewReader(line))
	if err != nil {
		t.Fatalf("ParseJSONL failed on >64 KiB line: %v", err)
	}
	if len(snap.Regions.Regions) != 800 || len(snap.Regions.Machines) != 800 {
		t.Fatalf("unexpected large parse counts: regions=%d machines=%d", len(snap.Regions.Regions), len(snap.Regions.Machines))
	}
}

func TestStrictErrorsAndRunnerValidation(t *testing.T) {
	badHeld := []string{
		`{"abi":2,"in_memory":1,"put_away":0,"room":0,"layers":1,"regions":1,"extra":9}`,
		`{"abi":2,"in_memory":1}`,
		`{"abi":2,"in_memory":1,"put_away":0,"room":0,"layers":1,"regions":1} {}`,
		`not json`,
	}
	for _, s := range badHeld {
		if _, err := ParseHeld([]byte(s)); err == nil {
			t.Errorf("ParseHeld(%q): expected error", s)
		}
	}
	if _, err := ParseHold([]byte(`{"layer":"mch_a.1","held":true}`)); err == nil {
		t.Error("ParseHold(held=true without runs/bytes): expected error")
	}
	if _, err := ParseHold([]byte(`{"layer":"","held":false}`)); err == nil {
		t.Error("ParseHold(empty layer): expected error")
	}
	if _, err := ParseJSONL(strings.NewReader(`{"unknown":123}` + "\n")); err == nil {
		t.Error("ParseJSONL(unrecognized record): expected error")
	}

	// Runner path validation.
	for _, badPath := range []string{"virtax-module-look", "/usr/bin/../bin/virtax-module-look", "/bin/x;id"} {
		if _, err := NewRunner(badPath); err == nil {
			t.Errorf("NewRunner(%q): expected error", badPath)
		}
	}
	r, err := NewRunner("")
	if err != nil {
		t.Fatalf("NewRunner default failed: %v", err)
	}
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		if _, err := r.Held(context.Background()); !errors.Is(err, ErrNotAvailable) {
			t.Fatalf("expected ErrNotAvailable on %s/%s, got %v", runtime.GOOS, runtime.GOARCH, err)
		}
	}
}

func ptrU64(v uint64) *uint64 { return &v }
