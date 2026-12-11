package fetch

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/codec"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

type sequenceGetter struct {
	chunkMapGetter
	batchCalls                    int
	corrupt, missing, unsupported bool
	requested                     int
}

func (g *sequenceGetter) GetMany(ctx context.Context, p store.Partition, ks []store.BatchKey, consume func(int, []byte) error) error {
	g.batchCalls++
	g.requested = len(ks)
	if g.unsupported {
		return store.ErrBatchUnsupported
	}
	for i, k := range ks {
		if e := ctx.Err(); e != nil {
			return e
		}
		if g.missing {
			return store.ErrNotFound
		}
		b := append([]byte(nil), g.chunks[k.Key]...)
		if g.corrupt {
			b[len(b)-1] ^= 1
		}
		if e := consume(i, b); e != nil {
			return e
		}
	}
	return nil
}
func sequenceFixture(t *testing.T) (Stream, *sequenceGetter, []sparse.Run, []byte) {
	t.Helper()
	g := &sequenceGetter{chunkMapGetter: chunkMapGetter{chunks: map[store.ContentKey][]byte{}}}
	dec := &countingChunkEncryptor{inner: &manifestcrypto.AESChunkEncryptor{}}
	m := &codec.Manifest{Version: codec.Version1, ImageSize: 32768}
	var keys [][32]byte
	var want []byte
	for i := 0; i < 2; i++ {
		p := bytes.Repeat([]byte{byte(i + 21)}, 8192)
		c, h, k, e := dec.inner.EncryptChunk(context.Background(), [32]byte{9}, p)
		if e != nil {
			t.Fatal(e)
		}
		g.chunks[h] = c
		keys = append(keys, k)
		m.Entries = append(m.Entries, codec.ChunkEntry{Offset: uint64(i * 16384), Size: 8192, CiphertextHash: h})
		want = append(want, p[:4096]...)
	}
	s := newTestManifestStream(m, keys, g, dec)
	var runs []sparse.Run
	for _, off := range []uint64{0, 16384} {
		r, e := s.RunAt(off, 4096)
		if e != nil {
			t.Fatal(e)
		}
		runs = append(runs, r)
	}
	return s, g, runs, want
}
func TestManifestRunSequenceAuthenticatesAndKeepsSelection(t *testing.T) {
	for _, mode := range []string{"ok", "corrupt", "missing", "unsupported", "foreign", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			s, g, runs, want := sequenceFixture(t)
			defer s.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "corrupt" {
				g.corrupt = true
			}
			if mode == "missing" {
				g.missing = true
			}
			if mode == "unsupported" {
				g.unsupported = true
			}
			if mode == "cancel" {
				cancel()
			}
			if mode == "foreign" {
				other, _, rs, _ := sequenceFixture(t)
				defer other.Close()
				runs[1] = rs[1]
			}
			var out bytes.Buffer
			handled, e := runs[0].(sparse.RunSequenceReader).ReadRunSequence(ctx, runs, func(p []byte) error { _, e := out.Write(p); return e })
			if mode == "ok" {
				if !handled || e != nil || !bytes.Equal(out.Bytes(), want) || g.batchCalls != 1 || g.requested != 2 || g.calls.Load() != 0 {
					t.Fatalf("%t %v calls=%d output=%d", handled, e, g.batchCalls, out.Len())
				}
			} else if mode == "unsupported" || mode == "foreign" {
				if handled || e != nil || out.Len() != 0 {
					t.Fatal("unsafe fallback")
				}
			} else if !handled || e == nil || out.Len() != 0 {
				t.Fatalf("accepted %s: %v", mode, e)
			}
		})
	}
}
func TestManifestRunSequenceCoalescesFragmentsOfSameChunk(t *testing.T) {
	s, g, runs, _ := sequenceFixture(t)
	defer s.Close()
	r, e := s.RunAt(4096, 4096)
	if e != nil {
		t.Fatal(e)
	}
	runs = append([]sparse.Run{runs[0], r}, runs[1:]...)
	var got int
	ok, e := runs[0].(sparse.RunSequenceReader).ReadRunSequence(context.Background(), runs, func(p []byte) error { got += len(p); return nil })
	if !ok || e != nil || g.requested != 2 || got != 12288 {
		t.Fatal(fmt.Sprint(ok, e, g.requested, got))
	}
}

func TestManifestSequenceKeepsPrefillLeasesAndEncodedSizeLimit(t *testing.T) {
	for _, mode := range []string{"prefill", "size"} {
		t.Run(mode, func(t *testing.T) {
			stream, g, runs, _ := sequenceFixture(t)
			defer stream.Close()
			s := stream.(*manifestStream)
			if mode == "prefill" {
				s.prefillStarted = true
			} else {
				s.m.Entries[0].Size = store.MaxBatchObjectBytes
			}
			handled, err := runs[0].(sparse.RunSequenceReader).ReadRunSequence(context.Background(), runs, func([]byte) error { t.Fatal("unexpected callback"); return nil })
			if handled || err != nil || g.batchCalls != 0 {
				t.Fatalf("unsafe fallback: %v %v %d", handled, err, g.batchCalls)
			}
		})
	}
}
