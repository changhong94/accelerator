package fetch

import (
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

func (g *onDemandGetter) GetMany(ctx context.Context, p store.Partition, keys []store.BatchKey, consume func(int, []byte) error) error {
	inner, ok := g.client.inner.(cache.BatchGetter)
	if !ok {
		return store.ErrBatchUnsupported
	}
	g.client.scheduler.beginOnDemand()
	defer g.client.scheduler.endOnDemand()
	return inner.GetMany(ctx, p, keys, consume)
}
