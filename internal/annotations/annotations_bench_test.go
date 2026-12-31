package annotations

import (
	"testing"
)

func BenchmarkParseValidAnnotations(b *testing.B) {
	raw := map[string]string{
		CheckpointOnReady: "true",
		TemplateKey:       "py312-fastapi:v1.2",
		HibernateAfter:    "60s",
		ExposeHost:        "api.demo.virtax.dev",
		LiveMove:          "worker-2",
		MaxLayerDepth:     "8",
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Parse(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseAnnotationsWithEgress(b *testing.B) {
	b.Run("DenyAll", func(b *testing.B) {
		raw := map[string]string{
			CheckpointOnReady: "true",
			TemplateKey:       "py312-fastapi:v1.2",
			HibernateAfter:    "60s",
			ExposeHost:        "api.demo.virtax.dev",
			Egress:            "none",
		}
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := Parse(raw); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Allowlist5", func(b *testing.B) {
		raw := map[string]string{
			CheckpointOnReady: "true",
			TemplateKey:       "py312-fastapi:v1.2",
			HibernateAfter:    "60s",
			ExposeHost:        "api.demo.virtax.dev",
			Egress:            "10.0.0.0/8,172.16.0.0/12,192.168.1.10,1.1.1.1,8.8.8.8",
		}
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := Parse(raw); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkComputeTemplateKey(b *testing.B) {
	in := TemplateInput{
		Image:       "ghcr.io/virtax/demo-api:v1",
		Command:     []string{"/app/server"},
		Args:        []string{"--port", "8080"},
		Env:         map[string]string{"ENV": "prod", "LOG_LEVEL": "info", "WORKERS": "4"},
		CPUs:        2,
		MemoryBytes: 1 << 30,
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = ComputeTemplateKey(in)
	}
}
