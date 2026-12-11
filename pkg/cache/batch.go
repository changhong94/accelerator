package cache

import (
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

// BatchGetter borrows each complete object to consume; it does not retain a
// new cache. Unsupported is allowed only before any object is delivered.
type BatchGetter interface {
	GetMany(context.Context, store.Partition, []store.BatchKey, func(int, []byte) error) error
}

func (s *storeOrigin) GetMany(ctx context.Context, p store.Partition, keys []store.BatchKey, consume func(int, []byte) error) error {
	g, ok := s.g.(store.BatchGetter)
	if !ok {
		return store.ErrBatchUnsupported
	}
	return g.GetMany(ctx, p, keys, consume)
}
