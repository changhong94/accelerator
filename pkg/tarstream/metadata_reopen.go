package tarstream

import (
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"io"
)

// RebindValidatedMetadata constructs fresh access objects from an already
// validated immutable layout. The caller MUST bind ra to the same immutable
// physical file version and authenticated scope before calling. It never parses
// a new layout, retains plaintext, or skips record authentication on data reads.
// It is not an entry point for externally supplied serialized metadata.
func RebindValidatedMetadata(source sparse.Source, ra io.ReaderAt) (sparse.Source, error) {
	clone := func(src sparse.Source, access io.ReaderAt) (sparse.Source, error) {
		old, ok := src.(*readerAtSource)
		if !ok {
			return nil, fmt.Errorf("unsupported cached source %T", src)
		}
		return &readerAtSource{meta: old.meta, ra: access, dataStart: old.dataStart, packedPrefix: old.packedPrefix}, nil
	}
	switch old := source.(type) {
	case *encryptedDigestedSource:
		if old.records.closed.Load() {
			return nil, fmt.Errorf("cached encrypted source closed")
		}
		records := &recordReaderAt{ra: ra, codec: old.records.codec, prefix: old.records.prefix, header: old.records.header, geometry: old.records.geometry}
		src, err := clone(old.Source, records)
		if err != nil {
			return nil, err
		}
		return &encryptedDigestedSource{Source: src, records: records, name: old.name, identity: old.identity, scheme: old.scheme, digest: old.digest}, nil
	case *digestedSource:
		src, err := clone(old.Source, ra)
		if err != nil {
			return nil, err
		}
		return &digestedSource{Source: src, name: old.name, identity: old.identity, scheme: old.scheme, digest: old.digest}, nil
	default:
		return nil, fmt.Errorf("unsupported cached source %T", source)
	}
}
