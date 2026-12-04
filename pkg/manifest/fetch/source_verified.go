package fetch

import (
	"crypto/sha256"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
)

// A private proof travels only with the exact retained immutable ciphertext
// lease. It is not a global hash cache: eviction/release drops the proof too.
// The authenticated manifest hash must match at consumption. Raw getter blobs
// and concurrent demand readers still take the original verification path.
type verifiedSourceBlob struct {
	cache.Blob
	hash [32]byte
}

func (b *verifiedSourceBlob) Clone() cache.Blob {
	return &verifiedSourceBlob{Blob: b.Blob.Clone(), hash: b.hash}
}
func sourceBlobVerified(b cache.Blob, expected [32]byte) bool {
	v, ok := b.(*verifiedSourceBlob)
	return ok && v.hash == expected
}

// Ownership is unchanged on either result: the caller releases the returned
// lease, including on error. No decoded payload or extra ciphertext is kept.
func authenticateSourceBlob(b cache.Blob, expected [32]byte) (cache.Blob, error) {
	if b == nil || sha256.Sum256(b.Bytes()) != expected {
		return b, readerr.Mark(fmt.Errorf("prefill ciphertext hash mismatch (corrupt or tampered source)"), false)
	}
	return &verifiedSourceBlob{Blob: b, hash: expected}, nil
}
