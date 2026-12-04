package fetch

import (
	"context"
	"crypto/sha256"
	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"testing"
)

func TestSourcePrefillOwnershipAndNoDecode(t *testing.T) {
	t.Setenv("KUASAR_SOURCE_PREFILL_AUTH", "")
	t.Setenv("KUASAR_SOURCE_FLIGHT_AUTH", "")
	g := &fixedPrefetchGetter{result: cache.CacheHit, blob: cache.NewMemBlob([]byte{1, 2, 3})}
	s := newPrefetchManifest(densePrefetchManifest(4096, 1), g)
	defer s.Close()
	// Authentication is default, but a nil decryptor remains safe:
	// loading never decrypts or installs guest pages.
	s.m.Entries[0].CiphertextHash = sha256.Sum256([]byte{1, 2, 3})
	n, e := PrefillSource(context.Background(), s, [][2]uint64{{0, 4096}}, 8192)
	if e != nil || n != 3 {
		t.Fatalf("%d %v", n, e)
	}
	b, e := s.loadChunkAt(context.Background(), 0, loadOnDemand)
	if e != nil || g.calls.Load() != 1 || b.Bytes()[0] != 1 {
		t.Fatal("prefilled data not consumed")
	}
	if !sourceBlobVerified(b, s.m.Entries[0].CiphertextHash) {
		t.Fatal("default proof missing")
	}
	b.Release()
	if len(s.prefilled) != 0 {
		t.Fatal("retained consumed ciphertext")
	}
}
func TestSourcePrefillRejectsBadRanges(t *testing.T) {
	g := &fixedPrefetchGetter{}
	s := newPrefetchManifest(densePrefetchManifest(4096, 1), g)
	defer s.Close()
	for _, r := range [][][2]uint64{{{0, 0}}, {{4095, 2}}, {{0, 4096}, {0, 1}}, {{0, 4096}}} {
		if _, e := PrefillSource(context.Background(), s, r, 2048); e == nil {
			t.Fatal("accepted invalid/budget range")
		}
	}
	if g.calls.Load() != 0 {
		t.Fatal("read before validation")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := PrefillSource(ctx, s, [][2]uint64{{0, 4096}}, 8192); e == nil {
		t.Fatal("ignored cancellation")
	}
}
func TestSourcePrefillStillAuthenticatesAndCloses(t *testing.T) {
	// The explicit compatibility mode must authenticate at demand instead.
	t.Setenv("KUASAR_SOURCE_PREFILL_AUTH", "0")
	for _, read := range []bool{false, true} {
		b := &prefetchObservedBlob{data: []byte{1, 2, 3}}
		g := &fixedPrefetchGetter{result: cache.CacheHit, blob: b}
		s := newPrefetchManifest(densePrefetchManifest(4096, 1), g)
		s.verifyContent = true
		if _, err := PrefillSource(context.Background(), s, [][2]uint64{{0, 4096}}, 8192); err != nil {
			t.Fatal(err)
		}
		if read {
			if _, err := s.ReadAt(context.Background(), make([]byte, 4096), 0); err == nil {
				t.Fatal("prefill bypassed authentication")
			}
		}
		s.Close()
		if b.releases.Load() != b.clones.Load()+1 {
			t.Fatalf("release count %d", b.releases.Load())
		}
	}
}
