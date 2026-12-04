package fetch

import (
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/cache"
)

type sourceFlight struct {
	done   chan struct{}
	refs   int
	blob   cache.Blob
	err    error
	verify bool
}

// Each waiting caller receives its own Blob reference. No transport read runs
// under the mutex; the shared reference is released after all waiters return.
func (s *manifestStream) loadSourceCoalesced(ctx context.Context, i uint64, kind loadKind, authenticate ...bool) (cache.Blob, error) {
	s.prefillMu.Lock()
	if s.sourceFlights == nil {
		s.sourceFlights = make(map[uint64]*sourceFlight)
	}
	f := s.sourceFlights[i]
	leader := f == nil
	if leader {
		f = &sourceFlight{done: make(chan struct{}), verify: len(authenticate) == 1 && authenticate[0] && s.verifyContent}
		s.sourceFlights[i] = f
	}
	f.refs++
	s.prefillMu.Unlock()
	if leader {
		f.blob, f.err = s.loadChunkRaw(ctx, i, kind)
		// Authenticate before waking waiters. Publishing a raw blob first
		// lets simultaneous prefill and demand hash the same lease twice.
		// No mutex spans I/O/hash; no extra ciphertext or plaintext is retained.
		if f.err == nil && f.blob != nil && f.verify {
			f.blob, f.err = authenticateSourceBlob(f.blob, s.m.Entries[i].CiphertextHash)
		}
		close(f.done)
	}
	select {
	case <-f.done:
	case <-ctx.Done():
	}
	s.prefillMu.Lock()
	defer s.prefillMu.Unlock()
	var b cache.Blob
	err := ctx.Err()
	if err == nil {
		err = f.err
		if f.blob != nil && err == nil {
			b = f.blob.Clone()
		}
	}
	f.refs--
	if f.refs == 0 {
		delete(s.sourceFlights, i)
		if f.blob != nil {
			f.blob.Release()
		}
	}
	return b, err
}
