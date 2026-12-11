package ingest

import (
	"bytes"
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"io"
	"testing"
)

type unsizedChunker struct{ chunker.Chunker }

func (c unsizedChunker) Chunk(r io.Reader, cb chunker.Callback) error {
	return c.Chunker.Chunk(struct{ io.Reader }{r}, cb)
}
func TestBoundedSparseIngestPreservesManifest(t *testing.T) {
	data := make([]byte, 2<<20)
	for i := range data {
		data[i] = byte((i * 13) % 251)
	}
	clear(data[24576:32768])
	src, e := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), []sparse.Extent{{Offset: 4096, Size: 4096}, {Offset: 16384, Size: 4096}, {Offset: 65536, Size: 4096}})
	if e != nil {
		t.Fatal(e)
	}
	c, e := chunker.New(chunker.Config{Mode: "cdc"})
	if e != nil {
		t.Fatal(e)
	}
	a, z := &observingStore{}, &observingStore{}
	for _, v := range []struct {
		s *observingStore
		c chunker.Chunker
	}{{a, c}, {z, unsizedChunker{c}}} {
		if _, e := NewIngester(testKeyFn, nil, v.s, v.c, testEncryptor()).Ingest(context.Background(), src, IngestOption{}); e != nil {
			t.Fatal(e)
		}
	}
	if a.manifestKey != z.manifestKey || !bytes.Equal(a.manifest, z.manifest) || a.chunkBytes.Load() != z.chunkBytes.Load() {
		t.Fatal("bounded reader changed publication identity or physical bytes")
	}
}
