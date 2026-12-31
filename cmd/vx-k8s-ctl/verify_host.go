package main

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"text/tabwriter"
)

const (
	checkPass = "PASS"
	checkWarn = "WARN"
	checkFail = "FAIL"
)

// HostFacts captures raw host properties so evaluation is pure and unit-testable.
type HostFacts struct {
	OS                    string `json:"os"`
	Arch                  string `json:"arch"`
	KernelRelease         string `json:"kernelRelease"`
	ProcVersion           string `json:"procVersion,omitempty"`
	KVMExists             bool   `json:"kvmExists"`
	KVMAccessible         bool   `json:"kvmAccessible"`
	MappingDirtyHelpers   string `json:"mappingDirtyHelpers,omitempty"` // "y", "m", "n", or "" (unknown/unreadable)
	KernelConfigSource    string `json:"kernelConfigSource,omitempty"`
	DMISysVendor          string `json:"dmiSysVendor,omitempty"`
	DMIProductName        string `json:"dmiProductName,omitempty"`
	VirtaxHostABI         string `json:"virtaxHostAbi,omitempty"` // raw parameter value, "" if absent
	VirtaxHostABISource   string `json:"virtaxHostAbiSource,omitempty"`
}

// HostCheck represents one evaluated Virtax v0.1.19 host requirement.
type HostCheck struct {
	Name    string `json:"name"`
	Status  string `json:"status"` // PASS | WARN | FAIL
	Actual  string `json:"actual"`
	Message string `json:"message"`
	FixHint string `json:"fixHint,omitempty"`
}

// HostReport aggregates all host checks for `vx-k8s-ctl verify-host`.
type HostReport struct {
	Compatible  bool        `json:"compatible"`
	Requirement string      `json:"requirement"`
	Facts       HostFacts   `json:"facts"`
	Checks      []HostCheck `json:"checks"`
}

func runVerifyHost(args []string) {
	fs := flag.NewFlagSet("verify-host", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "Emit machine-readable JSON output")
	_ = fs.Parse(args)

	report := EvaluateHost(CollectHostFacts())
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			fatal("encode verify-host JSON: %v", err)
		}
	} else {
		fmt.Print(formatHostReportText(report))
	}
	if !report.Compatible {
		os.Exit(1)
	}
}

// CollectHostFacts inspects the current host without mutating any state.
func CollectHostFacts() HostFacts {
	facts := HostFacts{
		OS:   runtime.GOOS,
		Arch: runtime.GOARCH,
	}
	if out, err := exec.Command("uname", "-m").Output(); err == nil {
		if m := strings.TrimSpace(string(out)); m != "" {
			facts.Arch = m
		}
	}
	if out, err := exec.Command("uname", "-r").Output(); err == nil {
		facts.KernelRelease = strings.TrimSpace(string(out))
	}
	facts.ProcVersion = readTrimmedFile("/proc/version")
	facts.DMISysVendor = readTrimmedFile("/sys/class/dmi/id/sys_vendor")
	facts.DMIProductName = readTrimmedFile("/sys/class/dmi/id/product_name")

	if _, err := os.Stat("/dev/kvm"); err == nil {
		facts.KVMExists = true
		if f, oErr := os.OpenFile("/dev/kvm", os.O_RDWR, 0); oErr == nil {
			_ = f.Close()
			facts.KVMAccessible = true
		}
	}

	val, src := readMappingDirtyHelpers(facts.KernelRelease)
	facts.MappingDirtyHelpers = val
	facts.KernelConfigSource = src

	// Support both /sys/module/virtax_host/parameters/abi and legacy abi_version.
	for _, p := range []string{
		"/sys/module/virtax_host/parameters/abi",
		"/sys/module/virtax_host/parameters/abi_version",
	} {
		if raw := readTrimmedFile(p); raw != "" {
			facts.VirtaxHostABI = raw
			facts.VirtaxHostABISource = p
			break
		}
	}
	return facts
}

// EvaluateHost checks HostFacts against every verified Virtax v0.1.19 requirement.
func EvaluateHost(f HostFacts) HostReport {
	checks := make([]HostCheck, 0, 7)

	// 1. CPU Architecture (x86-64 / amd64 ONLY — refuse arm64).
	normArch := strings.ToLower(strings.TrimSpace(f.Arch))
	if normArch == "x86_64" || normArch == "amd64" {
		checks = append(checks, HostCheck{
			Name:    "cpu_arch",
			Status:  checkPass,
			Actual:  f.Arch,
			Message: "x86-64 architecture supported",
		})
	} else {
		checks = append(checks, HostCheck{
			Name:    "cpu_arch",
			Status:  checkFail,
			Actual:  emptyFallback(f.Arch, "unknown"),
			Message: "unsupported CPU architecture (Virtax requires x86-64 ONLY; ARM64 is not supported)",
			FixHint: "Run Virtax workers on an x86-64 Linux 6.17+ (GCC-built kernel) host.",
		})
	}

	// 2. OS & Linux kernel version (>= 6.17).
	normOS := strings.ToLower(strings.TrimSpace(f.OS))
	if normOS != "linux" {
		checks = append(checks, HostCheck{
			Name:    "os_kernel",
			Status:  checkFail,
			Actual:  fmt.Sprintf("%s %s", emptyFallback(f.OS, "unknown"), f.KernelRelease),
			Message: "Virtax KVM requires x86-64 Linux 6.17+ (GCC-built kernel)",
			FixHint: "Use this host for local mockvirtax development/tests, and deploy Virtax workers on x86-64 Linux 6.17+ (GCC-built kernel).",
		})
	} else if maj, min, ok := parseKernelVersion(f.KernelRelease); !ok {
		checks = append(checks, HostCheck{
			Name:    "os_kernel",
			Status:  checkFail,
			Actual:  emptyFallback(f.KernelRelease, "unknown"),
			Message: "could not parse Linux kernel version",
			FixHint: "Ensure `uname -r` reports a Linux 6.17+ kernel version.",
		})
	} else if maj < 6 || (maj == 6 && min < 17) {
		checks = append(checks, HostCheck{
			Name:    "os_kernel",
			Status:  checkFail,
			Actual:  f.KernelRelease,
			Message: fmt.Sprintf("Linux kernel %d.%d is older than required 6.17+", maj, min),
			FixHint: "Upgrade to Linux 6.17+ (GCC-built), e.g. Ubuntu 26.04 x86-64 or Ubuntu 24.04 HWE (linux-generic-hwe-24.04) and reboot.",
		})
	} else {
		checks = append(checks, HostCheck{
			Name:    "os_kernel",
			Status:  checkPass,
			Actual:  f.KernelRelease,
			Message: "Linux kernel >= 6.17",
		})
	}

	// 3. Kernel compiler check (GCC required; refuse clang-built kernels).
	pv := strings.ToLower(f.ProcVersion)
	switch {
	case strings.Contains(pv, "clang"):
		checks = append(checks, HostCheck{
			Name:    "kernel_compiler",
			Status:  checkFail,
			Actual:  truncate(f.ProcVersion, 72),
			Message: "Clang-built kernel detected; Virtax requires a GCC-built kernel",
			FixHint: "Boot a GCC-built x86-64 Linux 6.17+ kernel before building/loading virtax_host.ko.",
		})
	case strings.Contains(pv, "gcc"):
		checks = append(checks, HostCheck{
			Name:    "kernel_compiler",
			Status:  checkPass,
			Actual:  truncate(f.ProcVersion, 72),
			Message: "GCC-built kernel detected",
		})
	case pv == "":
		checks = append(checks, HostCheck{
			Name:    "kernel_compiler",
			Status:  checkFail,
			Actual:  "unavailable (/proc/version missing)",
			Message: "cannot verify GCC-built kernel without /proc/version",
			FixHint: "Run on x86-64 Linux 6.17+ (GCC-built kernel) with /proc mounted.",
		})
	default:
		checks = append(checks, HostCheck{
			Name:    "kernel_compiler",
			Status:  checkFail,
			Actual:  truncate(f.ProcVersion, 72),
			Message: "kernel compiler string does not indicate GCC",
			FixHint: "Use a standard GCC-built x86-64 Linux 6.17+ kernel.",
		})
	}

	// 4. /dev/kvm existence & accessibility.
	switch {
	case f.KVMExists && f.KVMAccessible:
		checks = append(checks, HostCheck{
			Name:    "dev_kvm",
			Status:  checkPass,
			Actual:  "/dev/kvm (rw)",
			Message: "/dev/kvm present and accessible",
		})
	case f.KVMExists && !f.KVMAccessible:
		checks = append(checks, HostCheck{
			Name:    "dev_kvm",
			Status:  checkFail,
			Actual:  "/dev/kvm (permission denied)",
			Message: "/dev/kvm exists but is not readable/writable by current user",
			FixHint: "Add user to the kvm group (`sudo usermod -aG kvm $USER`) or run Virtax worker with CAP/group access to /dev/kvm.",
		})
	default:
		checks = append(checks, HostCheck{
			Name:    "dev_kvm",
			Status:  checkFail,
			Actual:  "missing",
			Message: "/dev/kvm does not exist",
			FixHint: "Enable Intel VT-x / AMD-V in BIOS or enable nested virtualization on the x86-64 Linux 6.17+ host.",
		})
	}

	// 5. CONFIG_MAPPING_DIRTY_HELPERS kernel config option.
	switch strings.ToLower(strings.TrimSpace(f.MappingDirtyHelpers)) {
	case "y":
		checks = append(checks, HostCheck{
			Name:    "config_mapping_dirty_helpers",
			Status:  checkPass,
			Actual:  "y",
			Message: fmt.Sprintf("CONFIG_MAPPING_DIRTY_HELPERS=y (%s)", emptyFallback(f.KernelConfigSource, "kernel config")),
		})
	case "n", "m":
		checks = append(checks, HostCheck{
			Name:    "config_mapping_dirty_helpers",
			Status:  checkFail,
			Actual:  f.MappingDirtyHelpers,
			Message: fmt.Sprintf("CONFIG_MAPPING_DIRTY_HELPERS=%s (Virtax requires =y)", f.MappingDirtyHelpers),
			FixHint: "Use a kernel built with CONFIG_MAPPING_DIRTY_HELPERS=y (e.g. Ubuntu 26.04 x86-64 or Ubuntu 24.04 HWE 6.17+).",
		})
	default:
		checks = append(checks, HostCheck{
			Name:    "config_mapping_dirty_helpers",
			Status:  checkWarn,
			Actual:  "unknown",
			Message: "could not locate /boot/config-<release> or /proc/config.gz to verify CONFIG_MAPPING_DIRTY_HELPERS",
			FixHint: "Confirm CONFIG_MAPPING_DIRTY_HELPERS=y in your running kernel config.",
		})
	}

	// 6. DMI check for Hetzner Cloud / unsupported nested-KVM environments.
	dmiCombined := strings.ToLower(strings.TrimSpace(f.DMISysVendor + " " + f.DMIProductName))
	if isUnsupportedHetznerCloud(dmiCombined) {
		checks = append(checks, HostCheck{
			Name:    "dmi_platform",
			Status:  checkFail,
			Actual:  strings.TrimSpace(f.DMISysVendor + " / " + f.DMIProductName),
			Message: "Hetzner Cloud VM detected (unsupported nested-KVM cloud environment)",
			FixHint: "Use bare-metal or verified nested-virt x86-64 Linux 6.17+ (GCC-built kernel) hardware instead.",
		})
	} else if dmiCombined == "" {
		checks = append(checks, HostCheck{
			Name:    "dmi_platform",
			Status:  checkWarn,
			Actual:  "unavailable",
			Message: "DMI vendor/product fields unavailable on this host",
			FixHint: "Verify target host is x86-64 Linux 6.17+ (GCC-built kernel) and not a Hetzner Cloud VM.",
		})
	} else {
		checks = append(checks, HostCheck{
			Name:    "dmi_platform",
			Status:  checkPass,
			Actual:  strings.TrimSpace(f.DMISysVendor + " / " + f.DMIProductName),
			Message: "not running on an unsupported Hetzner Cloud VM",
		})
	}

	// 7. virtax_host kernel module ABI == 2.
	abi := strings.TrimSpace(f.VirtaxHostABI)
	switch {
	case abi == "2":
		checks = append(checks, HostCheck{
			Name:    "virtax_host_abi",
			Status:  checkPass,
			Actual:  "2",
			Message: fmt.Sprintf("virtax_host kernel module ABI=2 (%s)", emptyFallback(f.VirtaxHostABISource, "/sys/module/virtax_host/parameters/abi")),
		})
	case abi == "":
		checks = append(checks, HostCheck{
			Name:    "virtax_host_abi",
			Status:  checkWarn,
			Actual:  "not loaded",
			Message: "virtax_host kernel module is not currently loaded",
			FixHint: "Install and load virtax_host.ko (ABI 2) on x86-64 Linux 6.17+ (GCC-built kernel) before starting Virtax workers.",
		})
	default:
		checks = append(checks, HostCheck{
			Name:    "virtax_host_abi",
			Status:  checkFail,
			Actual:  abi,
			Message: fmt.Sprintf("virtax_host kernel module ABI=%q (expected 2)", abi),
			FixHint: "Rebuild/upgrade virtax_host.ko from Virtax v0.1.19 so ABI parameter equals 2.",
		})
	}

	compatible := true
	for _, c := range checks {
		if c.Status == checkFail {
			compatible = false
			break
		}
	}
	return HostReport{
		Compatible:  compatible,
		Requirement: "x86-64 Linux 6.17+ (GCC-built kernel)",
		Facts:       f,
		Checks:      checks,
	}
}

func formatHostReportText(r HostReport) string {
	var b strings.Builder
	verdict := "COMPATIBLE"
	if !r.Compatible {
		verdict = "INCOMPATIBLE"
	}
	fmt.Fprintf(&b, "vx-k8s verify-host — %s (requirement: %s)\n", verdict, r.Requirement)
	fmt.Fprintf(&b, "%s\n", strings.Repeat("=", 86))
	w := tabwriter.NewWriter(&b, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "STATUS\tCHECK\tACTUAL\tDETAILS")
	for _, c := range r.Checks {
		fmt.Fprintf(w, "[%s]\t%s\t%s\t%s\n", c.Status, c.Name, c.Actual, c.Message)
	}
	_ = w.Flush()
	var hints []string
	for _, c := range r.Checks {
		if c.Status == checkFail && c.FixHint != "" {
			hints = append(hints, fmt.Sprintf("  - %s: %s", c.Name, c.FixHint))
		}
	}
	if len(hints) > 0 {
		fmt.Fprintf(&b, "%s\nActionable fixes:\n%s\n", strings.Repeat("-", 86), strings.Join(hints, "\n"))
	}
	return b.String()
}

func parseKernelVersion(release string) (major, minor int, ok bool) {
	s := strings.TrimSpace(release)
	parts := strings.Split(s, ".")
	if len(parts) < 2 {
		return 0, 0, false
	}
	maj, err := strconv.Atoi(leadingDigits(parts[0]))
	if err != nil {
		return 0, 0, false
	}
	minStr := leadingDigits(parts[1])
	if minStr == "" {
		return 0, 0, false
	}
	minVer, err := strconv.Atoi(minStr)
	if err != nil {
		return 0, 0, false
	}
	return maj, minVer, true
}

func leadingDigits(s string) string {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return s[:i]
}

func isUnsupportedHetznerCloud(dmiLower string) bool {
	if !strings.Contains(dmiLower, "hetzner") {
		return false
	}
	return strings.Contains(dmiLower, "vserver") || strings.Contains(dmiLower, "cloud")
}

func readTrimmedFile(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func readMappingDirtyHelpers(kernelRelease string) (val, source string) {
	if kernelRelease != "" {
		bootCfg := "/boot/config-" + kernelRelease
		if f, err := os.Open(bootCfg); err == nil {
			defer f.Close()
			if v, found := scanKernelConfigFlag(f, "CONFIG_MAPPING_DIRTY_HELPERS"); found {
				return v, bootCfg
			}
			return "n", bootCfg
		}
	}
	if f, err := os.Open("/proc/config.gz"); err == nil {
		defer f.Close()
		gz, gErr := gzip.NewReader(f)
		if gErr == nil {
			defer gz.Close()
			if v, found := scanKernelConfigFlag(gz, "CONFIG_MAPPING_DIRTY_HELPERS"); found {
				return v, "/proc/config.gz"
			}
			return "n", "/proc/config.gz"
		}
	}
	return "", ""
}

func scanKernelConfigFlag(r io.Reader, flagName string) (string, bool) {
	prefix := flagName + "="
	unset := "# " + flagName + " is not set"
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix), true
		}
		if line == unset {
			return "n", true
		}
	}
	return "", false
}

func emptyFallback(s, fb string) string {
	if strings.TrimSpace(s) == "" {
		return fb
	}
	return s
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max-3] + "..."
}
