package fetch

import (
	"context"
	"crypto/sha256"
	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"testing"
)

func TestSourceVerifiedProofAndLease(t *testing.T) {
	raw := &prefetchObservedBlob{data: []byte{1, 2, 3}}
	hash := sha256.Sum256(raw.data)
	b, err := authenticateSourceBlob(raw, hash)
	if err != nil || !sourceBlobVerified(b, hash) || sourceBlobVerified(raw, hash) {
		t.Fatal("missing or forged proof", err)
	}
	wrong := hash
	wrong[0] ^= 1
	if sourceBlobVerified(b, wrong) {
		t.Fatal("proof reused for wrong authenticated hash")
	}
	clone := b.Clone()
	b.Release()
	if !sourceBlobVerified(clone, hash) || len(clone.Bytes()) != 3 {
		t.Fatal("clone lost immutable lease/proof")
	}
	clone.Release()
	if raw.releases.Load() != raw.clones.Load()+1 {
		t.Fatal("lease imbalance")
	}
}

func TestSourcePrefillAuthenticationRejectsCorruption(t *testing.T) {
	t.Setenv("KUASAR_SOURCE_PREFILL_AUTH", "1")
	for _, bad := range []bool{false, true} {
		raw := &prefetchObservedBlob{data: []byte{1, 2, 3}}
		g := &fixedPrefetchGetter{result: cache.CacheHit, blob: raw}
		s := newPrefetchManifest(densePrefetchManifest(4096, 1), g)
		s.verifyContent = true
		s.m.Entries[0].CiphertextHash = sha256.Sum256(raw.data)
		if bad {
			s.m.Entries[0].CiphertextHash[0] ^= 1
		}
		_, err := PrefillSource(context.Background(), s, [][2]uint64{{0, 4096}}, 8192)
		if (err != nil) != bad {
			t.Fatalf("bad=%t err=%v", bad, err)
		}
		if bad && len(s.prefilled) != 0 {
			t.Fatal("published corrupt blob")
		}
		if !bad {
			b, err := s.loadChunkAt(context.Background(), 0, loadOnDemand)
			if err != nil || !sourceBlobVerified(b, s.m.Entries[0].CiphertextHash) {
				t.Fatal("proof was not handed off", err)
			}
			b.Release()
		}
		s.Close()
		if raw.releases.Load() != raw.clones.Load()+1 {
			t.Fatal("lease imbalance")
		}
	}
}
