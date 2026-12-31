package provider

import (
	"testing"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func BenchmarkRunningPodStatus(b *testing.B) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "bench"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "app", Image: "ghcr.io/demo/api:v1"},
			},
		},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = runningPodStatus(pod, "mch_bench0001", "10.244.0.10", false)
	}
}

func BenchmarkTerminatedPodStatusFromPlaced(b *testing.B) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "bench"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "app", Image: "ghcr.io/demo/api:v1"},
			},
		},
	}
	mc := &clusterpb.Placed{
		Id:    "mch_bench0001",
		Ended: &clusterpb.Placed_Code{Code: 137},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = terminatedPodStatusFromPlaced(pod, mc, "MachineStopped")
	}
}

func BenchmarkPodResourceLabels(b *testing.B) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "bench-worker-01"},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = podResourceLabels(pod)
	}
}

func BenchmarkFormatLogLine(b *testing.B) {
	line := &insidepb.Line{
		At:   timestamppb.Now(),
		Line: "INFO request handled method=GET path=/v1/health status=200 duration_ms=1.42",
	}
	b.Run("NoTimestamp", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = formatLogLine(line, false)
		}
	})
	b.Run("WithTimestamp", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = formatLogLine(line, true)
		}
	})
	b.Run("PooledStreamWithTimestamp", func(b *testing.B) {
		buf := getLogBuf()
		defer putLogBuf(buf)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			formatLogLineTo(buf, line, true)
		}
	})
}
