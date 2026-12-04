package fetch

import (
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"sync/atomic"
	"testing"
	"time"
)

type sourceFlightGetter struct {
	calls atomic.Int32
	gate  chan struct{}
}

func (g *sourceFlightGetter) Get(ctx context.Context, _ store.Partition, _ store.ContentKey) (cache.CacheResult, cache.Blob, error) {
	g.calls.Add(1)
	select {
	case <-g.gate:
		return cache.CacheHit, cache.NewMemBlob([]byte{9}), nil
	case <-ctx.Done():
		return cache.CacheMiss, nil, ctx.Err()
	}
}
func TestSourceFlightSharesReadAndCancellation(t *testing.T) {
	for _, cancelWaiter := range []bool{false, true} {
		g := &sourceFlightGetter{gate: make(chan struct{})}
		s := newPrefetchManifest(densePrefetchManifest(4096, 1), g)
		a := make(chan error, 1)
		b := make(chan error, 1)
		go func() {
			v, e := s.loadSourceCoalesced(context.Background(), 0, loadOnDemand)
			if v != nil {
				if v.Bytes()[0] != 9 {
					panic("bad data")
				}
				v.Release()
			}
			a <- e
		}()
		deadline := time.Now().Add(time.Second)
		for g.calls.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			v, e := s.loadSourceCoalesced(ctx, 0, loadOnDemand)
			if v != nil {
				v.Release()
			}
			b <- e
		}()
		for {
			s.prefillMu.Lock()
			f := s.sourceFlights[0]
			ready := f != nil && f.refs == 2
			s.prefillMu.Unlock()
			if ready {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("waiter not registered")
			}
			time.Sleep(time.Millisecond)
		}
		if cancelWaiter {
			cancel()
			if e := <-b; e != context.Canceled {
				t.Fatal(e)
			}
		}
		close(g.gate)
		if e := <-a; e != nil {
			t.Fatal(e)
		}
		if !cancelWaiter {
			if e := <-b; e != nil {
				t.Fatal(e)
			}
		}
		cancel()
		if g.calls.Load() != 1 {
			t.Fatal("duplicate read")
		}
		s.Close()
	}
}

func TestSourceFlightSharesAuthenticatedLease(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		g := &sourceFlightGetter{gate: make(chan struct{})}
		s := newPrefetchManifest(densePrefetchManifest(4096, 1), g)
		s.verifyContent = true
		hash := sha256.Sum256([]byte{9})
		if corrupt {
			hash[0] ^= 1
		}
		s.m.Entries[0].CiphertextHash = hash
		results := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() {
				b, err := s.loadSourceCoalesced(context.Background(), 0, loadOnDemand, true)
				if b != nil {
					defer b.Release()
				}
				if corrupt {
					if err == nil || b != nil {
						results <- fmt.Errorf("corrupt flight exposed blob")
						return
					}
				} else if err != nil || !sourceBlobVerified(b, hash) {
					results <- fmt.Errorf("proof lost: %v", err)
					return
				}
				results <- nil
			}()
		}
		deadline := time.Now().Add(time.Second)
		for {
			s.prefillMu.Lock()
			f := s.sourceFlights[0]
			joined := f != nil && f.refs == 2
			s.prefillMu.Unlock()
			if joined {
				break
			}
			if time.Now().After(deadline) {
				close(g.gate)
				t.Fatal("waiters not joined")
			}
			time.Sleep(time.Millisecond)
		}
		close(g.gate)
		for i := 0; i < 2; i++ {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if g.calls.Load() != 1 {
			t.Fatal("duplicated source read")
		}
		s.Close()
	}
}
