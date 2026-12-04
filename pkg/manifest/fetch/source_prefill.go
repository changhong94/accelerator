package fetch

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/cache"
)

var prefillPageTouch atomic.Uint32

// PrefillSource warms only source bytes. It never installs guest pages or
// bypasses normal content verification/decryption. Demand reads can overlap
// this single preparation task; in-flight ciphertext reads share ownership.
// Ranges are performance hints, not authority to change snapshot contents.
// Remote blobs are owned until demand, post-Ready expiry, or stream Close.
func PrefillSource(ctx context.Context, stream Stream, ranges [][2]uint64, budget uint64) (uint64, error) {
	var end, total uint64
	for _, r := range ranges {
		if r[1] == 0 || r[0] < end || r[0] > stream.Size() || r[1] > stream.Size()-r[0] || r[1] > budget-total {
			return 0, fmt.Errorf("invalid or over-budget prefill range")
		}
		end = r[0] + r[1]
		total += r[1]
	}
	switch s := stream.(type) {
	case *manifestStream:
		var indices []uint64
		var planned uint64
		for i, e := range s.m.Entries {
			if e.IsZero {
				continue
			}
			for _, r := range ranges {
				if e.Offset < r[0]+r[1] && r[0] < e.Offset+uint64(e.Size) {
					if uint64(e.Size) > budget-planned {
						return 0, fmt.Errorf("prefill chunks exceed budget")
					}
					planned += uint64(e.Size)
					indices = append(indices, uint64(i))
					break
				}
			}
		}
		// A configured ciphertext profile authenticates while loading by default.
		// The proof travels with its immutable lease; no plaintext is prepared.
		// Explicit zero values retain the original path for controlled comparisons.
		authenticate := s.verifyContent && os.Getenv("KUASAR_SOURCE_PREFILL_AUTH") != "0"
		authenticateFlight := authenticate && os.Getenv("KUASAR_SOURCE_FLIGHT_AUTH") != "0"
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var mu sync.Mutex
		var first error
		var bytes uint64
		s.prefillMu.Lock()
		if s.prefilled == nil {
			s.prefilled = make(map[uint64]cache.Blob)
		}
		s.prefillDemanded = make(map[uint64]bool)
		s.prefillStarted = true
		s.prefillMu.Unlock()
		defer func() { s.prefillMu.Lock(); s.prefillDemanded = nil; s.prefillMu.Unlock() }()
		jobs := make(chan uint64)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for index := range jobs {
					s.prefillMu.Lock()
					skip := s.prefillDemanded[index] || s.prefillExpired || s.prefillClosed
					s.prefillMu.Unlock()
					if skip {
						continue
					}
					b, err := s.loadSourceCoalesced(ctx, index, loadOnDemand, authenticateFlight)
					if err == nil && authenticate && !sourceBlobVerified(b, s.m.Entries[index].CiphertextHash) {
						b, err = authenticateSourceBlob(b, s.m.Entries[index].CiphertextHash)
					}
					if err == nil {
						// Bundle blobs may be mmap-backed: retaining a lease alone does not fault pages in.
						data := b.Bytes()
						var touched uint32
						for i := 0; i < len(data); i += 4096 {
							touched += uint32(data[i])
						}
						if len(data) > 0 {
							touched += uint32(data[len(data)-1])
						}
						prefillPageTouch.Add(touched)
					}
					mu.Lock()
					if err == nil && uint64(len(b.Bytes())) > budget-bytes {
						err = fmt.Errorf("prefill ciphertext exceeds budget")
					}
					if err != nil {
						if b != nil {
							b.Release()
						}
						if first == nil {
							first = err
							cancel()
						}
					} else {
						bytes += uint64(len(b.Bytes()))
						s.prefillMu.Lock()
						if s.prefillDemanded[index] || s.prefillExpired || s.prefillClosed {
							b.Release()
						} else {
							s.prefilled[index] = b
						}
						s.prefillMu.Unlock()
					}
					mu.Unlock()
				}
			}()
		}
	send:
		for _, i := range indices {
			select {
			case jobs <- i:
			case <-ctx.Done():
				break send
			}
		}
		close(jobs)
		wg.Wait()
		if first == nil {
			first = ctx.Err()
		}
		if first != nil {
			return 0, first
		}
		return bytes, nil
	default:
		return 0, fmt.Errorf("source prefill unsupported for %T", stream)
	}
}
