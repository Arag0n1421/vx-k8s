package cowstats

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func build32MachineFixture() ([]byte, *Snapshot) {
	const GiB uint64 = 1 << 30
	const MiB uint64 = 1 << 20
	var regionItems []string
	var machineItems []string
	for i := 0; i < 32; i++ {
		mid := fmt.Sprintf("mch_%02d", i)
		regionItems = append(regionItems, fmt.Sprintf(
			`{"region":"reg_%02d","own":"%s.1","memory":"virtax-%s","machine":"%s","size":%d,"held":%d,"away":%d,"taken":true,"mapped":true}`,
			i, mid, mid, mid, GiB, uint64(8+i%5)*MiB, uint64(i%3)*MiB,
		))
		machineItems = append(machineItems, fmt.Sprintf(
			`"%s":{"size":%d,"held":%d,"away":%d}`,
			mid, GiB, uint64(8+i%5)*MiB, uint64(i%3)*MiB,
		))
	}
	stream := strings.Join([]string{
		fmt.Sprintf(`{"abi":2,"in_memory":%d,"put_away":%d,"room":%d,"layers":33,"regions":32}`, 512*MiB+320*MiB, 32*MiB, 128*GiB),
		fmt.Sprintf(`{"regions":[%s],"machines":{%s}}`, strings.Join(regionItems, ","), strings.Join(machineItems, ",")),
		fmt.Sprintf(`{"layer":"pt_base.0","held":true,"runs":1,"bytes":%d}`, 512*MiB),
	}, "\n") + "\n"
	raw := []byte(stream)
	snap, err := ParseJSONL(bytes.NewReader(raw))
	if err != nil {
		panic(err)
	}
	return raw, snap
}

func BenchmarkParseJSONL32Machines(b *testing.B) {
	raw, _ := build32MachineFixture()
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	var r bytes.Reader
	for i := 0; i < b.N; i++ {
		r.Reset(raw)
		if _, err := ParseJSONL(&r); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkComputeSummary32Machines(b *testing.B) {
	_, snap := build32MachineFixture()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = ComputeSummary(snap)
	}
}
