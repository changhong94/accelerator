package chunker

import (
	"bytes"
	"io"
	"math/rand"
	"reflect"
	"testing"
)

func TestLimitedCDCMatchesUnbounded(t *testing.T) {
	for _, n := range []int{0, 1, 4095, 4096, 4097, 131071, 131072, 524288, 1048576, 1048577, 6 << 20} {
		for _, zero := range []bool{false, true} {
			b := make([]byte, n)
			if !zero {
				rand.New(rand.NewSource(int64(n))).Read(b)
			}
			var a, c []ChunkResult
			if e := chunkCDC(bytes.NewReader(b), 128<<10, 512<<10, 1<<20, func(x ChunkResult) error { a = append(a, x); return nil }); e != nil {
				t.Fatal(e)
			}
			if e := chunkCDC(io.LimitReader(bytes.NewReader(b), int64(n)), 128<<10, 512<<10, 1<<20, func(x ChunkResult) error { c = append(c, x); return nil }); e != nil {
				t.Fatal(e)
			}
			if !reflect.DeepEqual(a, c) {
				t.Fatalf("different chunks n=%d zero=%v", n, zero)
			}
		}
	}
}
func BenchmarkCDCSmallSegment(b *testing.B) {
	data := bytes.Repeat([]byte{7}, 4096)
	for _, limited := range []bool{false, true} {
		name := "unbounded"
		if limited {
			name = "bounded"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var r io.Reader = bytes.NewReader(data)
				if limited {
					r = io.LimitReader(r, int64(len(data)))
				}
				if e := chunkCDC(r, 128<<10, 512<<10, 1<<20, func(ChunkResult) error { return nil }); e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}
