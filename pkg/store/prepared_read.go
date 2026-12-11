package store

import (
	"context"
	"errors"
)

var ErrObjectTooLarge = errors.New("store: object exceeds declared bound")

// PreparedRead pins one opened object, not its payload. Size is a resource
// reservation only; consumers must still authenticate all returned bytes.
// Read must reject truncation or growth beyond Size. The caller owns Close.
type PreparedRead interface {
	Size() uint32
	Read(context.Context) ([]byte, error)
	Close() error
}

// PreparedGetter avoids reserving an uncompressed bound for a compressed
// object. Preparing does not read or prefetch the body. Unsupported backends
// return ErrBatchUnsupported before acquiring a handle.
type PreparedGetter interface {
	PrepareGet(context.Context, Generation, Partition, ContentKey, uint32) (bool, PreparedRead, error)
}
