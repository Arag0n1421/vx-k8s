package annotations

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseValidAnnotations(t *testing.T) {
	raw := map[string]string{
		CheckpointOnReady: "true",
		TemplateKey:       "py312-fastapi:v1.2_ok",
		Point:             "pnt_a1b2c3d4e5f6",
		HibernateAfter:    "60s",
		ExposeHost:        "api.demo.virtax.dev",
		LiveMove:          "worker-2",
		LastMovePauseMs:   "31",
		MaxLayerDepth:     "6",
		"unrelated/key":   "ignored;value/with/../chars",
	}

	spec, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse() unexpected error: %v", err)
	}
	if !spec.CheckpointOnReady {
		t.Error("expected CheckpointOnReady=true")
	}
	if spec.TemplateKey != "py312-fastapi:v1.2_ok" {
		t.Errorf("TemplateKey = %q", spec.TemplateKey)
	}
	if spec.PointID != "pnt_a1b2c3d4e5f6" {
		t.Errorf("PointID = %q", spec.PointID)
	}
	if !spec.HasHibernateAfter || spec.HibernateAfter != 60*time.Second || spec.HibernateAfterClamped {
		t.Errorf("HibernateAfter = %v clamped=%v", spec.HibernateAfter, spec.HibernateAfterClamped)
	}
	if spec.ExposeHost != "api.demo.virtax.dev" {
		t.Errorf("ExposeHost = %q", spec.ExposeHost)
	}
	if spec.LiveMoveTarget != "worker-2" {
		t.Errorf("LiveMoveTarget = %q", spec.LiveMoveTarget)
	}
	if !spec.HasLastMovePauseMs || spec.LastMovePauseMs != 31 {
		t.Errorf("LastMovePauseMs = %d", spec.LastMovePauseMs)
	}
	if spec.MaxLayerDepth != 6 {
		t.Errorf("MaxLayerDepth = %d", spec.MaxLayerDepth)
	}
}

func TestParseHibernateAfterClamping(t *testing.T) {
	cases := []struct {
		raw     string
		want    time.Duration
		clamped bool
	}{
		{"1s", MinHibernateAfter, true},
		{"5s", 5 * time.Second, false},
		{"2m30s", 150 * time.Second, false},
		{"72h", MaxHibernateAfter, true},
	}
	for _, tc := range cases {
		spec, err := Parse(map[string]string{HibernateAfter: tc.raw})
		if err != nil {
			t.Fatalf("Parse(%q) unexpected error: %v", tc.raw, err)
		}
		if spec.HibernateAfter != tc.want || spec.HibernateAfterClamped != tc.clamped {
			t.Errorf("Parse(%q) = (%v, clamped=%v), want (%v, clamped=%v)",
				tc.raw, spec.HibernateAfter, spec.HibernateAfterClamped, tc.want, tc.clamped)
		}
	}
}

func TestParseRejectsInvalidValues(t *testing.T) {
	bad := []struct {
		name string
		raw  map[string]string
	}{
		{"bad bool", map[string]string{CheckpointOnReady: "yes"}},
		{"traversal template key", map[string]string{TemplateKey: "foo/../bar"}},
		{"shell template key", map[string]string{TemplateKey: "foo;id"}},
		{"oversized value", map[string]string{TemplateKey: strings.Repeat("a", MaxValueLength+1)}},
		{"bad fork-from format", map[string]string{ForkFrom: "only-pod"}},
		{"fork-from traversal", map[string]string{ForkFrom: "default/../kube-system"}},
		{"fork-from uppercase", map[string]string{ForkFrom: "Default/MyPod"}},
		{"fork-from extra slash", map[string]string{ForkFrom: "a/b/c"}},
		{"fork-from shell", map[string]string{ForkFrom: "default/pod$(id)"}},
		{"mutually exclusive point and fork-from", map[string]string{ForkFrom: "default/seed", Point: "pnt_a1b2c3d4e5f6"}},
		{"bad point prefix", map[string]string{Point: "mch_a1b2c3d4e5f6"}},
		{"bad point short", map[string]string{Point: "pnt_ab"}},
		{"bad point shell", map[string]string{Point: "pnt_abc123;whoami"}},
		{"bad point traversal", map[string]string{Point: "pnt_abc..123"}},
		{"zero duration", map[string]string{HibernateAfter: "0s"}},
		{"negative duration", map[string]string{HibernateAfter: "-10s"}},
		{"unparseable duration", map[string]string{HibernateAfter: "forever"}},
		{"hostname with scheme", map[string]string{ExposeHost: "https://api.example.com"}},
		{"hostname with port", map[string]string{ExposeHost: "api.example.com:8080"}},
		{"hostname with path", map[string]string{ExposeHost: "api.example.com/health"}},
		{"hostname ipv4 literal", map[string]string{ExposeHost: "169.254.169.254"}},
		{"hostname loopback ipv4", map[string]string{ExposeHost: "127.0.0.1"}},
		{"hostname localhost", map[string]string{ExposeHost: "localhost"}},
		{"hostname sub localhost", map[string]string{ExposeHost: "api.localhost"}},
		{"node with shell", map[string]string{LiveMove: "worker-1 && halt"}},
		{"negative pause ms", map[string]string{LastMovePauseMs: "-1"}},
		{"depth zero", map[string]string{MaxLayerDepth: "0"}},
		{"depth too large", map[string]string{MaxLayerDepth: "65"}},
		{"control char", map[string]string{TemplateKey: "foo\nbar"}},
	}

	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.raw)
			if err == nil {
				t.Fatalf("expected error for %s (%v), got nil", tc.name, tc.raw)
			}
			var vErr *ValidationError
			if !errors.As(err, &vErr) {
				t.Fatalf("expected *ValidationError, got %T: %v", err, err)
			}
		})
	}
}

func TestComputeTemplateKeyDeterministicAndCollisionSafe(t *testing.T) {
	a := TemplateInput{
		Image:       "ghcr.io/example/app:1.0",
		Command:     []string{"/bin/sh", "-c"},
		Args:        []string{"echo", "hi"},
		Env:         map[string]string{"B": "2", "A": "1"},
		CPUs:        2,
		MemoryBytes: 1 << 30,
	}
	b := TemplateInput{
		Image:       "ghcr.io/example/app:1.0",
		Command:     []string{"/bin/sh", "-c"},
		Args:        []string{"echo", "hi"},
		Env:         map[string]string{"A": "1", "B": "2"},
		CPUs:        2,
		MemoryBytes: 1 << 30,
	}
	ka, kb := ComputeTemplateKey(a), ComputeTemplateKey(b)
	if ka != kb {
		t.Fatalf("expected identical keys regardless of env insertion order: %q vs %q", ka, kb)
	}
	if !strings.HasPrefix(ka, "tpl_") || len(ka) != 36 {
		t.Fatalf("unexpected key format: %q", ka)
	}

	// Length-prefixing prevents boundary ambiguity between ["ab","c"] and ["a","bc"].
	c := a
	c.Args = []string{"ab", "c"}
	d := a
	d.Args = []string{"a", "bc"}
	if ComputeTemplateKey(c) == ComputeTemplateKey(d) {
		t.Fatal("length-prefixed template keys collided on differing arg boundaries")
	}

	// Resource changes alter the key.
	e := a
	e.CPUs = 4
	if ComputeTemplateKey(e) == ka {
		t.Fatal("expected CPU change to produce a distinct template key")
	}
}
