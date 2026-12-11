//go:build linux

package fs

import (
	"golang.org/x/sys/unix"
	"path/filepath"
	"testing"
)

func TestObjectLayoutRejectsFIFOWithoutWriter(t *testing.T) {
	root := t.TempDir()
	if err := unix.Mkfifo(filepath.Join(root, ObjectLayoutFile), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Root: root}); err == nil {
		t.Fatal("FIFO layout marker accepted")
	}
}
