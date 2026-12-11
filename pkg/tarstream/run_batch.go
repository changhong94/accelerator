package tarstream

import (
	"context"
	"fmt"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// ReadRunBatch gathers already selected Data runs when their packed bytes are
// contiguous in this exact source. Logical holes are not read or installed.
// The ordinary ReaderAt remains the authority, including every encrypted
// record's authentication. No decoded records survive this call.
func (r tarSourceRun[S]) ReadRunBatch(ctx context.Context, dst []byte, runs []sparse.Run) (bool, error) {
	s, ok := any(r.source).(*readerAtSource)
	if !ok || len(runs) == 0 {
		return false, nil
	}
	var first, next int64
	used := uint64(0)
	for i, run := range runs {
		part, ok := run.(tarSourceRun[*readerAtSource])
		if !ok || part.source != s || part.kind != sparse.Data {
			return false, nil
		}
		if part.end <= part.offset || part.end > uint64(s.logical) {
			return true, fmt.Errorf("tarstream: invalid batch run")
		}
		idx := s.extentAt(part.offset)
		if idx >= len(s.extents) {
			return false, nil
		}
		e := s.extents[idx]
		if part.offset < uint64(e.Offset) || part.end > uint64(e.Offset+e.Size) {
			return false, nil
		}
		physical := s.dataStart + s.packedPrefix[idx] + int64(part.offset) - e.Offset
		if i == 0 {
			first = physical
		} else if physical != next {
			return false, nil
		}
		count := part.end - part.offset
		if used > uint64(len(dst)) || count > uint64(len(dst))-used {
			return true, fmt.Errorf("tarstream: batch output too small")
		}
		used += count
		next = physical + int64(count)
	}
	if used != uint64(len(dst)) {
		return true, fmt.Errorf("tarstream: batch output size mismatch")
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	return true, readAtFull(s.ra, dst, first)
}
