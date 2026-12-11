package fs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ObjectLayoutFile fixes the layout for the lifetime of an offline-prepared
// store root. Absence means the original two-level layout. Never toggle a live
// root: prepare a separate complete root and publish this marker last, after
// syncing its files/directories. This avoids silently hiding existing objects.
const ObjectLayoutFile = ".object-layout"
const ShallowObjectLayout = "prefix-1-v1\n"

func readObjectLayout(root string) (bool, error) {
	f, err := openLayoutNoFollow(filepath.Join(root, ObjectLayoutFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("fs: object layout: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("fs: object layout is not regular")
	}
	b, err := io.ReadAll(io.LimitReader(f, 64))
	if err != nil {
		return false, err
	}
	if string(b) != ShallowObjectLayout {
		return false, fmt.Errorf("fs: unsupported object layout %q", b)
	}
	return true, nil
}
