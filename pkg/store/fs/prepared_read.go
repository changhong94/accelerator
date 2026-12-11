package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

func (s *Store) PrepareGet(ctx context.Context, generation store.Generation, partition store.Partition, key store.ContentKey, maxBytes uint32) (bool, store.PreparedRead, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	if s.directIO {
		return false, nil, store.ErrBatchUnsupported
	}
	if err := validateGeneration(generation); err != nil {
		return false, nil, err
	}
	f, err := openReadNoFollow(s.objectPath(partition, generation, key))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("object is not a regular file (mode %s)", info.Mode())
	}
	if err == nil && (info.Size() < 0 || uint64(info.Size()) > uint64(maxBytes) || uint64(info.Size()) > uint64(store.MaxBatchObjectBytes)) {
		err = store.ErrObjectTooLarge
	}
	if err != nil {
		_ = f.Close()
		return false, nil, err
	}
	return true, &preparedRead{file: f, size: uint32(info.Size())}, nil
}

type preparedRead struct {
	file *os.File
	size uint32
}

func (r *preparedRead) Size() uint32 { return r.size }
func (r *preparedRead) Close() error { return r.file.Close() }
func (r *preparedRead) Read(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data := make([]byte, int(r.size))
	if _, err := io.ReadFull(r.file, data); err != nil {
		return nil, err
	}
	var extra [1]byte
	if n, err := r.file.Read(extra[:]); n != 0 || err != io.EOF {
		return nil, fmt.Errorf("object changed during read: extra=%d err=%v", n, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}
