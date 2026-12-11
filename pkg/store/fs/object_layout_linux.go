//go:build linux

package fs

import (
	"golang.org/x/sys/unix"
	"os"
)

func openLayoutNoFollow(path string) (*os.File, error) {
	// A malformed FIFO marker must be rejected by f.Stat, not block store startup.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}
