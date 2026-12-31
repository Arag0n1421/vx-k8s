// Package annotations parses and strictly validates Kubernetes pod annotations
// under the virtax.dev/ namespace.
package annotations

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// Prefix scopes all Virtax Kubernetes pod annotations.
	Prefix = "virtax.dev/"

	// CheckpointOnReady opts a pod into warm Point capture once ready ("true"/"false").
	CheckpointOnReady = Prefix + "checkpoint-on-ready"
	// TemplateKey overrides the deterministic SHA-256 template cache key.
	TemplateKey = Prefix + "template-key"
	// ForkFrom requests cloning from an existing pod's checkpoint ("<namespace>/<pod>").
	ForkFrom = Prefix + "fork-from"
	// Point requests cloning directly from an explicit Virtax point ID ("pnt_...").
	Point = Prefix + "point"
	// HibernateAfter sets the idle scale-to-zero hibernation timeout (clamped to [5s, 24h]).
	HibernateAfter = Prefix + "hibernate-after"
	// ExposeHost registers a Virtax Host ingress (http/tls/pass modes only) pointing
	// at the pod with wakes=true. Note: Virtax --wakes does NOT trigger on SSH
	// gateways or raw internal/east-west TCP connections.
	ExposeHost = Prefix + "expose-host"
	// LiveMove triggers live migration of the backing microVM to the named worker node.
	LiveMove = Prefix + "live-move"
	// LastMovePauseMs is written back by the controller after a live move completes.
	LastMovePauseMs = Prefix + "last-move-pause-ms"
	// MaxLayerDepth overrides the CoW snapshot chain limit before automatic flattening.
	MaxLayerDepth = Prefix + "max-layer-depth"
	// Network overrides the default Virtax network ID attached to the pod microVM.
	Network = Prefix + "network"
	// Egress enforces per-pod IPv4 egress policy via Virtax eBPF maps:
	// either "none" (deny-all) or a comma-separated IPv4 CIDR/IP allowlist.
	Egress = Prefix + "egress"

	// MinHibernateAfter is the lower clamp bound for hibernate-after.
	MinHibernateAfter = 5 * time.Second
	// MaxHibernateAfter is the upper clamp bound for hibernate-after.
	MaxHibernateAfter = 24 * time.Hour

	// DefaultMaxLayerDepth matches Virtax's verified copy-on-write chain limit.
	DefaultMaxLayerDepth = 8
	// MinMaxLayerDepth is the minimum permitted max-layer-depth.
	MinMaxLayerDepth = 1
	// MaxMaxLayerDepth is the upper sanity bound for max-layer-depth.
	MaxMaxLayerDepth = 64

	// MaxEgressRules matches Virtax v0.1.19 worker/network/maps MOST_RULES = 32.
	MaxEgressRules = 32
	// MaxEgressAllowEntries caps allowlists that require a trailing 0.0.0.0/0
	// deny rule because worker/ebpf/src/egress.rs::first_match defaults to
	// allow on fallthrough.
	MaxEgressAllowEntries = MaxEgressRules - 1

	// MaxValueLength bounds any virtax.dev/ annotation value against oversized inputs.
	MaxValueLength = 512
	// MaxEgressValueLength accommodates up to 32 IPv4 CIDR entries (max ~608 bytes).
	MaxEgressValueLength = 1024
	// MaxNetworkIDLength bounds virtax.dev/network identifiers.
	MaxNetworkIDLength = 128
	// MaxTemplateKeyLength bounds virtax.dev/template-key length.
	MaxTemplateKeyLength = 128
	// MaxDurationStringLength bounds virtax.dev/hibernate-after raw string length.
	MaxDurationStringLength = 32
)

var (
	// forbiddenSubstrings catches traversal and shell metacharacter injection attempts.
	forbiddenChars = ";|&$`()<>'\"\\*?[]{}!~\r\n\t "
)

// ValidationError collects one or more annotation validation errors.
type ValidationError struct {
	Issues []Issue
}

// Issue identifies a single invalid annotation key and the reason it failed.
type Issue struct {
	Key     string `json:"key"`
	Value   string `json:"value,omitempty"`
	Message string `json:"message"`
}

func (e *ValidationError) Error() string {
	if e == nil || len(e.Issues) == 0 {
		return "annotations: invalid"
	}
	parts := make([]string, len(e.Issues))
	for i, iss := range e.Issues {
		parts[i] = fmt.Sprintf("%s: %s", iss.Key, iss.Message)
	}
	return "invalid virtax annotations: " + strings.Join(parts, "; ")
}

// Spec holds validated, strongly typed Virtax pod annotations.
type Spec struct {
	CheckpointOnReady     bool          `json:"checkpointOnReady"`
	TemplateKey           string        `json:"templateKey,omitempty"`
	ForkFromNamespace     string        `json:"forkFromNamespace,omitempty"`
	ForkFromPod           string        `json:"forkFromPod,omitempty"`
	PointID               string        `json:"pointId,omitempty"`
	HasHibernateAfter     bool          `json:"hasHibernateAfter"`
	HibernateAfter        time.Duration `json:"hibernateAfter,omitempty"`
	HibernateAfterClamped bool          `json:"hibernateAfterClamped,omitempty"`
	ExposeHost            string        `json:"exposeHost,omitempty"`
	LiveMoveTarget        string        `json:"liveMoveTarget,omitempty"`
	HasLastMovePauseMs    bool          `json:"hasLastMovePauseMs"`
	LastMovePauseMs       int64         `json:"lastMovePauseMs,omitempty"`
	MaxLayerDepth         int           `json:"maxLayerDepth"`
	NetworkID             string        `json:"networkId,omitempty"`
	HasEgress             bool          `json:"hasEgress"`
	EgressDenyAll         bool          `json:"egressDenyAll,omitempty"`
	EgressAllowCIDRs      []string      `json:"egressAllowCidrs,omitempty"`
}

// ForkFromRef returns "<namespace>/<pod>" when virtax.dev/fork-from is set.
func (s Spec) ForkFromRef() string {
	if s.ForkFromNamespace == "" || s.ForkFromPod == "" {
		return ""
	}
	return s.ForkFromNamespace + "/" + s.ForkFromPod
}

// Parse validates all virtax.dev/ annotations in raw and returns a typed Spec.
// Unknown keys outside the virtax.dev/ prefix are ignored. A single ValidationError
// containing every failing annotation is returned when validation fails.
func Parse(raw map[string]string) (Spec, error) {
	spec := Spec{
		MaxLayerDepth: DefaultMaxLayerDepth,
	}
	if len(raw) == 0 {
		return spec, nil
	}

	var issues []Issue
	addIssue := func(key, val, msg string) {
		if len(val) > 64 {
			val = val[:64] + "..."
		}
		issues = append(issues, Issue{Key: key, Value: val, Message: msg})
	}

	checkBase := func(key, val string) bool {
		if len(val) > MaxValueLength {
			addIssue(key, val, fmt.Sprintf("exceeds maximum length %d", MaxValueLength))
			return false
		}
		if strings.Contains(val, "..") {
			addIssue(key, val, "path traversal sequence '..' is not allowed")
			return false
		}
		for i := 0; i < len(val); i++ {
			b := val[i]
			if b < 0x20 || b == 0x7f {
				addIssue(key, val, "control characters are not allowed")
				return false
			}
		}
		return true
	}

	if val, ok := raw[CheckpointOnReady]; ok {
		if checkBase(CheckpointOnReady, val) {
			switch val {
			case "true":
				spec.CheckpointOnReady = true
			case "false":
				spec.CheckpointOnReady = false
			default:
				addIssue(CheckpointOnReady, val, `must be exactly "true" or "false"`)
			}
		}
	}

	if val, ok := raw[TemplateKey]; ok {
		if checkBase(TemplateKey, val) {
			if err := ValidateTemplateKey(val); err != nil {
				addIssue(TemplateKey, val, err.Error())
			} else {
				spec.TemplateKey = val
			}
		}
	}

	if val, ok := raw[ForkFrom]; ok {
		if checkBase(ForkFrom, val) {
			ns, pod, err := ParseForkFrom(val)
			if err != nil {
				addIssue(ForkFrom, val, err.Error())
			} else {
				spec.ForkFromNamespace = ns
				spec.ForkFromPod = pod
			}
		}
	}

	if val, ok := raw[Point]; ok {
		if checkBase(Point, val) {
			if err := ValidatePointID(val); err != nil {
				addIssue(Point, val, err.Error())
			} else {
				spec.PointID = val
			}
		}
	}

	if spec.PointID != "" && spec.ForkFromPod != "" {
		addIssue(ForkFrom, spec.ForkFromRef(), "mutually exclusive with "+Point)
	}

	if val, ok := raw[HibernateAfter]; ok {
		if checkBase(HibernateAfter, val) {
			d, clamped, err := ParseHibernateAfter(val)
			if err != nil {
				addIssue(HibernateAfter, val, err.Error())
			} else {
				spec.HasHibernateAfter = true
				spec.HibernateAfter = d
				spec.HibernateAfterClamped = clamped
			}
		}
	}

	if val, ok := raw[ExposeHost]; ok {
		if checkBase(ExposeHost, val) {
			if err := ValidateHostname(val); err != nil {
				addIssue(ExposeHost, val, err.Error())
			} else {
				spec.ExposeHost = val
			}
		}
	}

	if val, ok := raw[LiveMove]; ok {
		if checkBase(LiveMove, val) {
			if err := ValidateNodeName(val); err != nil {
				addIssue(LiveMove, val, err.Error())
			} else {
				spec.LiveMoveTarget = val
			}
		}
	}

	if val, ok := raw[LastMovePauseMs]; ok {
		if checkBase(LastMovePauseMs, val) {
			ms, err := strconv.ParseInt(val, 10, 64)
			if err != nil || ms < 0 {
				addIssue(LastMovePauseMs, val, "must be a non-negative integer millisecond value")
			} else {
				spec.HasLastMovePauseMs = true
				spec.LastMovePauseMs = ms
			}
		}
	}

	if val, ok := raw[MaxLayerDepth]; ok {
		if checkBase(MaxLayerDepth, val) {
			depth, err := strconv.Atoi(val)
			if err != nil || depth < MinMaxLayerDepth || depth > MaxMaxLayerDepth {
				addIssue(MaxLayerDepth, val, fmt.Sprintf("must be an integer in [%d, %d]", MinMaxLayerDepth, MaxMaxLayerDepth))
			} else {
				spec.MaxLayerDepth = depth
			}
		}
	}

	if val, ok := raw[Network]; ok {
		if checkBase(Network, val) {
			if err := ValidateNetworkID(val); err != nil {
				addIssue(Network, val, err.Error())
			} else {
				spec.NetworkID = val
			}
		}
	}

	if val, ok := raw[Egress]; ok {
		egressOK := true
		if len(val) > MaxEgressValueLength {
			addIssue(Egress, val, fmt.Sprintf("exceeds maximum length %d", MaxEgressValueLength))
			egressOK = false
		} else if strings.Contains(val, "..") {
			addIssue(Egress, val, "path traversal sequence '..' is not allowed")
			egressOK = false
		} else {
			for i := 0; i < len(val); i++ {
				if val[i] < 0x20 || val[i] == 0x7f {
					addIssue(Egress, val, "control characters are not allowed")
					egressOK = false
					break
				}
			}
		}
		if egressOK {
			denyAll, cidrs, err := ParseEgress(val)
			if err != nil {
				addIssue(Egress, val, err.Error())
			} else {
				spec.HasEgress = true
				spec.EgressDenyAll = denyAll
				spec.EgressAllowCIDRs = cidrs
			}
		}
	}

	if len(issues) > 0 {
		sort.Slice(issues, func(i, j int) bool { return issues[i].Key < issues[j].Key })
		return Spec{}, &ValidationError{Issues: issues}
	}
	return spec, nil
}

// ValidateTemplateKey validates an explicit virtax.dev/template-key value.
func ValidateTemplateKey(v string) error {
	if v == "" {
		return errors.New("must not be empty")
	}
	if len(v) > MaxTemplateKeyLength {
		return fmt.Errorf("exceeds maximum length %d", MaxTemplateKeyLength)
	}
	if hasForbiddenChars(v) || strings.Contains(v, "/") || strings.Contains(v, "..") {
		return errors.New("contains forbidden path or shell characters")
	}
	if !isValidTemplateKey(v) {
		return errors.New("must match ^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$")
	}
	return nil
}

// ParseForkFrom parses and validates "<namespace>/<pod>" using RFC 1123 subdomain rules.
func ParseForkFrom(v string) (namespace, pod string, err error) {
	if hasForbiddenChars(v) || strings.Contains(v, "..") {
		return "", "", errors.New("contains forbidden path or shell characters")
	}
	slash := strings.IndexByte(v, '/')
	if slash < 0 || strings.IndexByte(v[slash+1:], '/') >= 0 {
		return "", "", errors.New(`must be in "<namespace>/<pod>" format`)
	}
	ns, name := v[:slash], v[slash+1:]
	if !IsDNS1123Subdomain(ns) {
		return "", "", fmt.Errorf("invalid namespace %q (must be DNS-1123 subdomain)", ns)
	}
	if !IsDNS1123Subdomain(name) {
		return "", "", fmt.Errorf("invalid pod name %q (must be DNS-1123 subdomain)", name)
	}
	return ns, name, nil
}

// ValidatePointID strictly validates a Virtax point identifier ("pnt_...").
func ValidatePointID(v string) error {
	if len(v) < 8 || len(v) > 68 {
		return errors.New("length must be between 8 and 68 characters")
	}
	if hasForbiddenChars(v) || strings.Contains(v, "/") || strings.Contains(v, "..") {
		return errors.New("contains forbidden path or shell characters")
	}
	if !isValidPointID(v) {
		return errors.New(`must match "pnt_<alphanumeric[-alphanumeric]*>"`)
	}
	return nil
}

// ParseHibernateAfter parses a Go duration string and clamps it to [5s, 24h].
func ParseHibernateAfter(v string) (d time.Duration, clamped bool, err error) {
	if v == "" {
		return 0, false, errors.New("must not be empty")
	}
	if len(v) > MaxDurationStringLength {
		return 0, false, fmt.Errorf("exceeds maximum length %d", MaxDurationStringLength)
	}
	if hasForbiddenChars(v) || strings.Contains(v, "/") {
		return 0, false, errors.New("contains forbidden characters")
	}
	parsed, parseErr := time.ParseDuration(v)
	if parseErr != nil {
		return 0, false, fmt.Errorf("invalid Go duration: %w", parseErr)
	}
	if parsed <= 0 {
		return 0, false, errors.New("duration must be positive")
	}
	if parsed < MinHibernateAfter {
		return MinHibernateAfter, true, nil
	}
	if parsed > MaxHibernateAfter {
		return MaxHibernateAfter, true, nil
	}
	return parsed, false, nil
}

// ValidateHostname verifies an RFC 1123 hostname without scheme, port, path,
// bare IP literal, or loopback hostname.
func ValidateHostname(v string) error {
	if hasForbiddenChars(v) || strings.Contains(v, "/") || strings.Contains(v, ":") || strings.Contains(v, "..") {
		return errors.New("must be a bare hostname without scheme, port, path, or shell characters")
	}
	if isIPv4Literal(v) {
		return errors.New("must be a DNS hostname, not an IP literal")
	}
	if v == "localhost" || strings.HasSuffix(v, ".localhost") {
		return errors.New("loopback hostname localhost is not permitted")
	}
	if !IsDNS1123Subdomain(v) {
		return errors.New("must be a valid RFC 1123 hostname")
	}
	return nil
}

// ValidateNodeName verifies a Virtax worker node identifier.
func ValidateNodeName(v string) error {
	if hasForbiddenChars(v) || strings.Contains(v, "/") || strings.Contains(v, "..") {
		return errors.New("contains forbidden path or shell characters")
	}
	if !IsDNS1123Subdomain(v) {
		return errors.New("must be a valid DNS-1123 node name")
	}
	return nil
}

// ValidateNetworkID verifies a Virtax network identifier (such as "net_..." or
// a DNS-1123 network name) for virtax.dev/network.
func ValidateNetworkID(v string) error {
	if v == "" {
		return errors.New("must not be empty")
	}
	if len(v) > MaxNetworkIDLength {
		return fmt.Errorf("exceeds maximum length %d", MaxNetworkIDLength)
	}
	if hasForbiddenChars(v) || strings.Contains(v, "/") || strings.Contains(v, "..") {
		return errors.New("contains forbidden path or shell characters")
	}
	if !isASCIIAlnum(v[0]) {
		return errors.New("must start with an alphanumeric character")
	}
	for i := 1; i < len(v); i++ {
		c := v[i]
		if isASCIIAlnum(c) || c == '_' || c == '-' || c == '.' {
			continue
		}
		return errors.New("must contain only ASCII alphanumeric characters, '_', '-', or '.'")
	}
	return nil
}

// ParseEgress parses virtax.dev/egress as either "none" (explicit deny-all) or
// a comma-separated list of IPv4 addresses/CIDRs. Bare IPv4 addresses are
// normalized to /32.
//
// Per Virtax v0.1.19 worker/network/maps/src/lib.rs (MOST_RULES = 32) and
// worker/ebpf/src/egress.rs (default-allow fallthrough on verdict::RULES),
// allowlists without 0.0.0.0/0 require one trailing ACTION_DENY 0.0.0.0/0 rule,
// limiting them to 31 allow entries (32 total eBPF slots).
func ParseEgress(v string) (denyAll bool, cidrs []string, err error) {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return false, nil, errors.New(`must be "none" or a comma-separated IPv4 CIDR/IP allowlist`)
	}
	if trimmed == "none" {
		return true, nil, nil
	}
	count := strings.Count(trimmed, ",") + 1
	if count > MaxEgressRules {
		return false, nil, fmt.Errorf("exceeds Virtax eBPF limit of %d egress rules (got %d)", MaxEgressRules, count)
	}
	out := make([]string, 0, count)
	hasDefaultAllow := false
	var normBuf [32]byte
	rem := trimmed
	for {
		var rawPart string
		if idx := strings.IndexByte(rem, ','); idx >= 0 {
			rawPart = rem[:idx]
			rem = rem[idx+1:]
		} else {
			rawPart = rem
			rem = ""
		}
		entry := strings.TrimSpace(rawPart)
		if entry == "" {
			return false, nil, errors.New("contains an empty CIDR/IP entry")
		}
		var pfx netip.Prefix
		if strings.IndexByte(entry, '/') >= 0 {
			p, pErr := netip.ParsePrefix(entry)
			if pErr != nil {
				return false, nil, fmt.Errorf("invalid CIDR %q: %w", entry, pErr)
			}
			pfx = p.Masked()
		} else {
			addr, aErr := netip.ParseAddr(entry)
			if aErr != nil {
				return false, nil, fmt.Errorf("invalid IP address %q: %w", entry, aErr)
			}
			if !addr.Is4() {
				return false, nil, fmt.Errorf("IPv6 address %q is not supported by Virtax v0.1.19 IPv4-only eBPF egress maps", entry)
			}
			pfx = netip.PrefixFrom(addr, 32)
		}
		if !pfx.Addr().Is4() {
			return false, nil, fmt.Errorf("IPv6 CIDR %q is not supported by Virtax v0.1.19 IPv4-only eBPF egress maps", entry)
		}
		nb := pfx.AppendTo(normBuf[:0])
		var norm string
		if len(nb) == len(entry) && string(nb) == entry {
			norm = entry
		} else {
			norm = string(nb)
		}
		dup := false
		for _, prev := range out {
			if prev == norm {
				dup = true
				break
			}
		}
		if !dup {
			if norm == "0.0.0.0/0" {
				hasDefaultAllow = true
			}
			out = append(out, norm)
		}
		if rem == "" {
			break
		}
	}
	if len(out) == 0 {
		return false, nil, errors.New(`must be "none" or a comma-separated IPv4 CIDR/IP allowlist`)
	}
	if !hasDefaultAllow && len(out) > MaxEgressAllowEntries {
		return false, nil, fmt.Errorf(
			"allowlist of %d entries exceeds Virtax eBPF capacity (%d allow + 1 trailing catch-all deny 0.0.0.0/0 = %d rules)",
			len(out), MaxEgressAllowEntries, MaxEgressRules,
		)
	}
	return false, out, nil
}

// IsDNS1123Subdomain reports whether s is a valid RFC 1123 DNS subdomain
// without heap allocations.
func IsDNS1123Subdomain(s string) bool {
	if len(s) == 0 || len(s) > 253 {
		return false
	}
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == '.' {
			if !isValidDNSLabel(s[start:i]) {
				return false
			}
			start = i + 1
		}
	}
	return true
}

func isValidDNSLabel(lbl string) bool {
	n := len(lbl)
	if n == 0 || n > 63 {
		return false
	}
	for i := 0; i < n; i++ {
		c := lbl[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlnum {
			continue
		}
		if c == '-' && i > 0 && i < n-1 {
			continue
		}
		return false
	}
	return true
}

func isValidPointID(v string) bool {
	if !strings.HasPrefix(v, "pnt_") || len(v) <= 4 {
		return false
	}
	prevDash := true // reject leading '-' right after "pnt_"
	for i := 4; i < len(v); i++ {
		c := v[i]
		if isASCIIAlnum(c) {
			prevDash = false
			continue
		}
		if c == '-' && !prevDash {
			prevDash = true
			continue
		}
		return false
	}
	return !prevDash
}

func isValidTemplateKey(v string) bool {
	if len(v) == 0 || len(v) > 128 || !isASCIIAlnum(v[0]) {
		return false
	}
	for i := 1; i < len(v); i++ {
		c := v[i]
		if isASCIIAlnum(c) || c == '.' || c == '_' || c == ':' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func isASCIIAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// isIPv4Literal reports whether v is a dotted-quad IPv4 literal without heap
// allocations (IPv6 literals are already rejected by the ':' check above).
func isIPv4Literal(v string) bool {
	parts := 0
	val := 0
	digits := 0
	for i := 0; i <= len(v); i++ {
		if i == len(v) || v[i] == '.' {
			if digits == 0 || val > 255 {
				return false
			}
			parts++
			val = 0
			digits = 0
			continue
		}
		c := v[i]
		if c < '0' || c > '9' {
			return false
		}
		val = val*10 + int(c-'0')
		digits++
		if digits > 3 {
			return false
		}
	}
	return parts == 4
}

func hasForbiddenChars(s string) bool {
	return strings.ContainsAny(s, forbiddenChars)
}

// TemplateInput captures the normalized workload specification hashed to form
// a deterministic warm-Point cache key when virtax.dev/template-key is absent.
type TemplateInput struct {
	Image       string
	Command     []string
	Args        []string
	Env         map[string]string
	WorkingDir  string
	User        string
	CPUs        uint32
	MemoryBytes uint64
}

// ComputeTemplateKey computes a collision-free length-prefixed SHA-256 digest
// over the normalized container spec using a stack-backed scratch buffer to
// minimize hot-path heap allocations.
func ComputeTemplateKey(in TemplateInput) string {
	var scratch [512]byte
	b := scratch[:0]
	b = appendStrField(b, "img", strings.TrimSpace(in.Image))
	b = appendSliceField(b, "cmd", in.Command)
	b = appendSliceField(b, "arg", in.Args)
	b = appendStrField(b, "wd", in.WorkingDir)
	b = appendStrField(b, "usr", in.User)
	b = appendU64Field(b, "cpu", uint64(in.CPUs))
	b = appendU64Field(b, "mem", in.MemoryBytes)

	var envStack [8]string
	var keys []string
	if len(in.Env) <= len(envStack) {
		keys = envStack[:0]
	} else {
		keys = make([]string, 0, len(in.Env))
	}
	for k := range in.Env {
		keys = append(keys, k)
	}
	// Insertion sort avoids interface boxing/heap escape for small env maps.
	if len(keys) <= 16 {
		for i := 1; i < len(keys); i++ {
			cur := keys[i]
			j := i - 1
			for j >= 0 && keys[j] > cur {
				keys[j+1] = keys[j]
				j--
			}
			keys[j+1] = cur
		}
	} else {
		sort.Strings(keys)
	}

	b = appendTagLen(b, "env", len(keys))
	for _, k := range keys {
		b = appendStrField(b, "k", k)
		b = appendStrField(b, "v", in.Env[k])
	}

	sum := sha256.Sum256(b)
	var out [36]byte
	out[0] = 't'
	out[1] = 'p'
	out[2] = 'l'
	out[3] = '_'
	hex.Encode(out[4:], sum[:16])
	return string(out[:])
}

func appendTagLen(b []byte, tag string, n int) []byte {
	b = append(b, tag...)
	return binary.BigEndian.AppendUint32(b, uint32(n))
}

func appendStrField(b []byte, tag, s string) []byte {
	b = appendTagLen(b, tag, len(s))
	return append(b, s...)
}

func appendSliceField(b []byte, tag string, vals []string) []byte {
	b = appendTagLen(b, tag, len(vals))
	for _, v := range vals {
		b = appendStrField(b, "i", v)
	}
	return b
}

func appendU64Field(b []byte, tag string, n uint64) []byte {
	b = appendTagLen(b, tag, 8)
	return binary.BigEndian.AppendUint64(b, n)
}
