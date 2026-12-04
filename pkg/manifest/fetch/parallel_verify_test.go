package fetch

import (
	"bytes"
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/codec"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"testing"
)

func TestParallelWholeChunkRejectsTamperedBytes(t *testing.T) {
	plain := make([]byte, 256<<10)
	// Incompressible deterministic bytes force a physical object above cutoff.
	x := uint32(1)
	for i := range plain {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		plain[i] = byte(x)
	}
	enc := &manifestcrypto.AESChunkEncryptor{}
	object, hash, key, err := enc.EncryptChunk(context.Background(), [32]byte{1}, plain)
	if err != nil {
		t.Fatal(err)
	}
	if len(object) < 64<<10 {
		t.Fatal("fixture too small")
	}
	object[len(object)/2] ^= 1
	getter := &chunkMapGetter{chunks: map[store.ContentKey][]byte{hash: object}}
	m := &codec.Manifest{Version: codec.Version1, ImageSize: uint64(len(plain)), Entries: []codec.ChunkEntry{{Size: uint32(len(plain)), CiphertextHash: hash}}}
	stream := newTestManifestStream(m, [][32]byte{key}, getter, &countingChunkEncryptor{inner: enc})
	defer stream.Close()
	dst := bytes.Repeat([]byte{0xa5}, len(plain))
	if n, err := stream.ReadAt(context.Background(), dst, 0); err == nil || n != 0 {
		t.Fatalf("tampered read=%d,%v", n, err)
	}
	if !bytes.Equal(dst, make([]byte, len(dst))) {
		t.Fatal("failed authentication exposed output")
	}
}
