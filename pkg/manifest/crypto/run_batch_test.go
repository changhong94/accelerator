package crypto

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
)

type batchRecordingReader struct {
	*bytes.Reader
	calls int
	last  int64
}

func (r *batchRecordingReader) ReadAt(p []byte, off int64) (int, error) {
	r.calls++
	r.last = off
	return r.Reader.ReadAt(p, off)
}

func TestPackedRunsAuthenticateAndKeepSourceBoundary(t *testing.T) {
	var key [32]byte
	key[0] = 73
	codec, err := NewTarStreamCodec(key)
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte{0x31}, 20<<10)
	holes := []sparse.Extent{{Offset: 4096, Size: 4096}, {Offset: 12288, Size: 4096}}
	artifact, scheme, digest := writeTarArtifact(t, codec, "snapshot", body, holes)
	reader := &batchRecordingReader{Reader: bytes.NewReader(artifact)}
	open := func() sparse.Source {
		s, _, err := tarstream.SourceAt(reader, int64(len(artifact)), "snapshot", tarstream.WithCodec(codec, true), tarstream.WithExpectedDigest(scheme, digest))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	source := open()
	defer source.(io.Closer).Close()
	runs := make([]sparse.Run, 0, 3)
	for _, off := range []uint64{0, 8192, 16384} {
		r, err := source.RunAt(off, 4096)
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, r)
	}
	batch := runs[0].(sparse.RunBatchReader)
	dst := make([]byte, 3*4096)
	reader.calls = 0
	handled, err := batch.ReadRunBatch(context.Background(), dst, runs)
	if !handled || err != nil || !bytes.Equal(dst, bytes.Repeat([]byte{0x31}, len(dst))) {
		t.Fatalf("packed read: %t %v", handled, err)
	}
	if reader.calls != 1 {
		t.Fatalf("packed physical reads=%d, want 1", reader.calls)
	}
	payloadOffset := reader.last
	// Skipping a present run is not a contiguous physical read. Do not silently
	// pull skipped pages into this request or modify the output on fallback.
	sentinel := bytes.Repeat([]byte{0x92}, 8192)
	reader.calls = 0
	if ok, err := batch.ReadRunBatch(context.Background(), sentinel, []sparse.Run{runs[0], runs[2]}); ok || err != nil || reader.calls != 0 || !bytes.Equal(sentinel, bytes.Repeat([]byte{0x92}, 8192)) {
		t.Fatalf("discontiguous fallback: %t %v", ok, err)
	}
	other := open()
	defer other.(io.Closer).Close()
	foreign, _ := other.RunAt(8192, 4096)
	reader.calls = 0
	if ok, err := batch.ReadRunBatch(context.Background(), sentinel, []sparse.Run{runs[0], foreign}); ok || err != nil || reader.calls != 0 {
		t.Fatalf("foreign reader crossed: %t %v", ok, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader.calls = 0
	if ok, err := batch.ReadRunBatch(ctx, dst, runs); !ok || !errors.Is(err, context.Canceled) || reader.calls != 0 {
		t.Fatalf("cancelled: %t %v", ok, err)
	}
	if ok, err := batch.ReadRunBatch(context.Background(), dst[:1], runs); !ok || err == nil {
		t.Fatalf("short dst: %t %v", ok, err)
	}
	// The ordinary AEAD record reader must reject payload mutation after open.
	artifact[payloadOffset+100] ^= 0x40
	if ok, err := batch.ReadRunBatch(context.Background(), dst, runs); !ok || err == nil {
		t.Fatalf("tampered payload accepted: %t %v", ok, err)
	}
	artifact[payloadOffset+100] ^= 0x40
	source.(io.Closer).Close()
	if ok, err := batch.ReadRunBatch(context.Background(), dst, runs); !ok || err == nil {
		t.Fatalf("closed authority accepted: %t %v", ok, err)
	}
}
