package fetch

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

// One request for an ordered, already selected delta. No additional pages are
// requested and no snapshot-sized ciphertext/plaintext cache is introduced.
// A single chunk scratch buffer replaces the parallel per-run decode buffers.
func (r *manifestDataRun) ReadRunSequence(ctx context.Context, runs []sparse.Run, emit func([]byte) error) (bool, error) {
	s := r.stream
	getter, ok := s.onDemandGetter.(cache.BatchGetter)
	if !ok || len(runs) == 0 || len(runs) > store.MaxBatchKeys {
		return false, nil
	}
	if emit == nil || s.decryptor == nil {
		return true, fmt.Errorf("fetch: invalid sequence consumer or decryptor")
	}
	indices := make([]uint64, 0, len(runs))
	starts := make([]int, 0, len(runs))
	keys := make([]store.BatchKey, 0, len(runs))
	var previousEnd uint64
	for i, run := range runs {
		p, ok := run.(*manifestDataRun)
		if !ok || p.stream != s {
			return false, nil
		}
		if p.chunkIndex >= uint64(len(s.m.Entries)) || p.chunkIndex >= uint64(len(s.keys)) {
			return true, fmt.Errorf("fetch: invalid sequence chunk")
		}
		e := s.m.Entries[p.chunkIndex]
		if e.IsZero || p.offset < e.Offset || p.end <= p.offset || p.end > e.Offset+uint64(e.Size) || (i > 0 && p.offset < previousEnd) {
			return true, fmt.Errorf("fetch: invalid sequence range")
		}
		if e.Size > crypto.MaxChunkDecodedSize || uint64(e.Size) > manifestChunkCacheMaxBytes || uint64(e.Size)+1 > store.MaxBatchObjectBytes {
			return false, nil
		}
		previousEnd = p.end
		if len(indices) == 0 || indices[len(indices)-1] != p.chunkIndex {
			if len(indices) > 0 && p.chunkIndex < indices[len(indices)-1] {
				return true, fmt.Errorf("fetch: nonmonotone sequence chunks")
			}
			indices = append(indices, p.chunkIndex)
			starts = append(starts, i)
			keys = append(keys, store.BatchKey{Key: e.CiphertextHash, MaxBytes: e.Size + 1})
		}
	}
	starts = append(starts, len(runs))
	// A source prefill owns retained leases and in-flight reads. Preserve that
	// path rather than issue a second batch over its existing work.
	s.prefillMu.Lock()
	prefilled := s.prefillStarted
	s.prefillMu.Unlock()
	if prefilled {
		return false, nil
	}
	begin := time.Now()
	var scratch []byte
	defer func() { clear(scratch[:cap(scratch)]) }()
	delivered, bytes := 0, 0
	accepted := false
	var verifyTime, decodeTime, emitTime time.Duration
	err := getter.GetMany(ctx, store.PartitionChunk, keys, func(index int, ciphertext []byte) error {
		accepted = true
		if err := ctx.Err(); err != nil {
			return err
		}
		if index != delivered || index >= len(indices) {
			return fmt.Errorf("fetch: batch callback index mismatch")
		}
		ci := indices[index]
		e := s.m.Entries[ci]
		beg := time.Now()
		if sha256.Sum256(ciphertext) != e.CiphertextHash {
			return readerr.Mark(fmt.Errorf("fetch: chunk %d: ciphertext hash mismatch", ci), false)
		}
		verifyTime += time.Since(beg)
		if cap(scratch) < int(e.Size) {
			clear(scratch[:cap(scratch)])
			scratch = make([]byte, e.Size)
		} else {
			scratch = scratch[:e.Size]
		}
		beg = time.Now()
		if err := s.decryptor.DecryptChunkTo(ctx, s.keys[ci], ciphertext, scratch); err != nil {
			clear(scratch)
			return err
		}
		decodeTime += time.Since(beg)
		beg = time.Now()
		for _, run := range runs[starts[index]:starts[index+1]] {
			if err := ctx.Err(); err != nil {
				return err
			}
			p := run.(*manifestDataRun)
			part := scratch[p.offset-e.Offset : p.end-e.Offset]
			if err := emit(part); err != nil {
				return err
			}
			bytes += len(part)
		}
		emitTime += time.Since(beg)
		delivered++
		return nil
	})
	if errors.Is(err, store.ErrBatchUnsupported) && !accepted {
		return false, nil
	}
	if err == nil && delivered != len(indices) {
		err = fmt.Errorf("fetch: incomplete sequence")
	}
	log.Printf("MANIFEST_RUN_SEQUENCE chunks=%d completed=%d runs=%d bytes=%d verify_ns=%d decode_ns=%d emit_ns=%d total_ns=%d ok=%t", len(indices), delivered, len(runs), bytes, verifyTime.Nanoseconds(), decodeTime.Nanoseconds(), emitTime.Nanoseconds(), time.Since(begin).Nanoseconds(), err == nil)
	return true, err
}

var _ sparse.RunSequenceReader = (*manifestDataRun)(nil)
