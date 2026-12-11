//go:build !linux

package fs

import "os"

func openLayoutNoFollow(path string) (*os.File, error) {
	// The non-Linux helper checks for a regular file before opening it.
	return openReadNoFollow(path)
}
