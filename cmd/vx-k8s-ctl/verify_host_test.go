package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestEvaluateHostFixtures(t *testing.T) {
	basePass := HostFacts{
		OS:                  "linux",
		Arch:                "x86_64",
		KernelRelease:       "7.0.0-1-generic",
		ProcVersion:         "Linux version 7.0.0-1-generic (buildd@ubuntu) (x86_64-linux-gnu-gcc-14 (Ubuntu 14.2.0) 14.2.0)",
		KVMExists:           true,
		KVMAccessible:       true,
		MappingDirtyHelpers: "y",
		KernelConfigSource:  "/boot/config-7.0.0-1-generic",
		DMISysVendor:        "Google",
		DMIProductName:      "Google Compute Engine",
		VirtaxHostABI:       "2",
		VirtaxHostABISource: "/sys/module/virtax_host/parameters/abi",
	}

	t.Run("Ubuntu26_x86_64_Kernel7_GCC_Pass", func(t *testing.T) {
		rep := EvaluateHost(basePass)
		if !rep.Compatible {
			t.Fatalf("expected Compatible=true, got false: %s", formatHostReportText(rep))
		}
		for _, c := range rep.Checks {
			if c.Status != checkPass {
				t.Errorf("check %s = %s (%s), want PASS", c.Name, c.Status, c.Message)
			}
		}
	})

	t.Run("ARM64_Fail", func(t *testing.T) {
		f := basePass
		f.Arch = "arm64"
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "cpu_arch", checkFail)
		if rep.Compatible {
			t.Fatal("expected ARM64 host to fail")
		}
	})

	t.Run("ClangKernel_Fail", func(t *testing.T) {
		f := basePass
		f.ProcVersion = "Linux version 6.17.1 (builder@host) (Ubuntu clang version 19.1.0)"
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "kernel_compiler", checkFail)
		if rep.Compatible {
			t.Fatal("expected clang-built kernel to fail")
		}
	})

	t.Run("HetznerCloud_Fail", func(t *testing.T) {
		f := basePass
		f.DMISysVendor = "Hetzner"
		f.DMIProductName = "vServer"
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "dmi_platform", checkFail)
		if rep.Compatible {
			t.Fatal("expected Hetzner Cloud VM DMI to fail")
		}
	})

	t.Run("Ubuntu24_Kernel68_Fail", func(t *testing.T) {
		f := basePass
		f.KernelRelease = "6.8.0-45-generic"
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "os_kernel", checkFail)
		if rep.Compatible {
			t.Fatal("expected kernel 6.8 to fail")
		}
	})

	t.Run("WrongVirtaxHostABI_Fail", func(t *testing.T) {
		f := basePass
		f.VirtaxHostABI = "1"
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "virtax_host_abi", checkFail)
		if rep.Compatible {
			t.Fatal("expected ABI 1 to fail")
		}
	})

	t.Run("MissingMappingDirtyHelpers_Fail", func(t *testing.T) {
		f := basePass
		f.MappingDirtyHelpers = "n"
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "config_mapping_dirty_helpers", checkFail)
		if rep.Compatible {
			t.Fatal("expected CONFIG_MAPPING_DIRTY_HELPERS=n to fail")
		}
	})

	t.Run("DevKVMMissing_Fail", func(t *testing.T) {
		f := basePass
		f.KVMExists = false
		f.KVMAccessible = false
		rep := EvaluateHost(f)
		assertCheckStatus(t, rep, "dev_kvm", checkFail)
		if rep.Compatible {
			t.Fatal("expected missing /dev/kvm to fail")
		}
	})
}

func assertCheckStatus(t *testing.T, rep HostReport, name, want string) {
	t.Helper()
	for _, c := range rep.Checks {
		if c.Name == name {
			if c.Status != want {
				t.Fatalf("check %s status=%s, want %s (%s)", name, c.Status, want, c.Message)
			}
			return
		}
	}
	t.Fatalf("check %s not found in report", name)
}

func TestParseKernelVersionAndConfigScan(t *testing.T) {
	cases := []struct {
		rel      string
		maj, min int
		ok       bool
	}{
		{"7.0.0-12-generic", 7, 0, true},
		{"6.17.0-rc1", 6, 17, true},
		{"6.8.0-45-generic", 6, 8, true},
		{"invalid", 0, 0, false},
	}
	for _, tc := range cases {
		maj, min, ok := parseKernelVersion(tc.rel)
		if ok != tc.ok || maj != tc.maj || min != tc.min {
			t.Errorf("parseKernelVersion(%q) = (%d,%d,%v), want (%d,%d,%v)", tc.rel, maj, min, ok, tc.maj, tc.min, tc.ok)
		}
	}

	cfg := "# example\nCONFIG_MAPPING_DIRTY_HELPERS=y\n"
	if v, found := scanKernelConfigFlag(bytes.NewBufferString(cfg), "CONFIG_MAPPING_DIRTY_HELPERS"); !found || v != "y" {
		t.Fatalf("scanKernelConfigFlag(y) = (%q,%v)", v, found)
	}
	cfgUnset := "# CONFIG_MAPPING_DIRTY_HELPERS is not set\n"
	if v, found := scanKernelConfigFlag(bytes.NewBufferString(cfgUnset), "CONFIG_MAPPING_DIRTY_HELPERS"); !found || v != "n" {
		t.Fatalf("scanKernelConfigFlag(unset) = (%q,%v)", v, found)
	}
}

func TestComputeHistogramAndMarkdownFormat(t *testing.T) {
	samples := make([]float64, 100)
	for i := 0; i < 100; i++ {
		samples[i] = float64(i + 1)
	}
	h := computeHistogram(samples)
	if h.Count != 100 || h.P50Ms != 50 || h.P90Ms != 90 || h.P99Ms != 99 || h.MaxMs != 100 {
		t.Fatalf("unexpected histogram: %+v", h)
	}
	md := formatBenchmarkMarkdown(benchmarkReport{
		Mode:             "SIMULATED",
		ScaleFactor:      0.25,
		Disclaimer:       "SIMULATED mode",
		Pods:             50,
		Templates:        5,
		WarmCaptures:     5,
		CloneCount:       45,
		CloneHitRatePct:  90.0,
		SpeedupVsColdP50: 7.5,
		ColdBoot:         h,
		WarmCapture:      h,
		WarmClone:        h,
		Hibernate:        h,
		Wake:             h,
		WakeMechanism:    "SimulateWakeOnRequest",
		UpstreamReferenceMs: map[string]int{
			"coldBootOCI": 685,
		},
	})
	if !strings.Contains(md, "MODE: SIMULATED") || !strings.Contains(md, "Virtax Upstream Reference") {
		t.Fatalf("markdown missing required headers:\n%s", md)
	}
}
