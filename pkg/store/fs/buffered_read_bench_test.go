package fs

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// Same file and safety checks; isolate the allocation/read strategy from RPC.
func BenchmarkBufferedReadAllocation(b *testing.B) {
	for _, size := range []int{4096, 16384, 262144} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "chunk")
			if err := os.WriteFile(path, bytes.Repeat([]byte{37}, size), 0600); err != nil {
				b.Fatal(err)
			}
			legacy := func(path string) ([]byte, error) {
				f, err := openReadNoFollow(path)
				if err != nil {
					return nil, err
				}
				defer f.Close()
				info, err := f.Stat()
				if err != nil {
					return nil, err
				}
				if !info.Mode().IsRegular() {
					return nil, fmt.Errorf("not regular")
				}
				return io.ReadAll(f)
			}
			for _, v := range []struct {
				name string
				read func(string) ([]byte, error)
			}{{"legacy", legacy}, {"exact", readBufferedFile}} {
				b.Run(v.name, func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(size))
					for i := 0; i < b.N; i++ {
						data, err := v.read(path)
						if err != nil || len(data) != size {
							b.Fatalf("read len=%d err=%v", len(data), err)
						}
					}
				})
			}
		})
	}
}
