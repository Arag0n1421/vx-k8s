package pointcache

import (
	"context"
	"testing"
	"time"
)

func BenchmarkCacheGetHit(b *testing.B) {
	c := New(Config{MaxEntries: 128, TTL: time.Minute})
	c.Put(Entry{Key: "tpl_hot", PointID: "pnt_hot00001", DiskID: "dsk_hot00001", Depth: 1})
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, ok := c.Get("tpl_hot"); !ok {
			b.Fatal("expected hit")
		}
	}
}

func BenchmarkCacheGetOrCaptureHit(b *testing.B) {
	c := New(Config{MaxEntries: 128, TTL: time.Minute})
	c.Put(Entry{Key: "tpl_hot", PointID: "pnt_hot00001", DiskID: "dsk_hot00001", Depth: 1})
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, hit, err := c.GetOrCapture(ctx, "tpl_hot", func(context.Context) (Entry, error) {
			b.Fatal("unexpected capture on cache hit")
			return Entry{}, nil
		}); err != nil || !hit {
			b.Fatalf("expected hit, got hit=%v err=%v", hit, err)
		}
	}
}
