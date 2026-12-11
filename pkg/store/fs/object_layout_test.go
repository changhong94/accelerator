package fs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestShallowLayoutRoundTrip(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, ObjectLayoutFile), []byte(ShallowObjectLayout), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("authenticated immutable payload")
	key := contentKey(payload)
	size := int64(len(payload))
	// Use the same partition/generation and full content key as legacy storage.
	h, err := s.OpenPut(testGeneration, "chunk", key, &size)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Write(payload); err != nil {
		t.Fatal(err)
	}
	if _, err = h.Commit(key, key); err != nil {
		t.Fatal(err)
	}
	s, err = New(Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	ok, data, err := s.Get(context.Background(), testGeneration, "chunk", key)
	if err != nil || !ok || !bytes.Equal(data, payload) {
		t.Fatalf("get: %v %v", ok, err)
	}
	ok, err = s.Exists(context.Background(), testGeneration, "chunk", key, &size)
	if err != nil || !ok {
		t.Fatalf("exists: %v %v", ok, err)
	}
	wrong := size + 1
	ok, err = s.Exists(context.Background(), testGeneration, "chunk", key, &wrong)
	if err != nil || ok {
		t.Fatalf("size check: %v %v", ok, err)
	}
	if err = os.Remove(s.objectPath("chunk", testGeneration, key)); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink("/dev/null", s.objectPath("chunk", testGeneration, key)); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Exists(context.Background(), testGeneration, "chunk", key, &size); err == nil {
		t.Fatal("symlink accepted")
	}
}
func TestUnknownObjectLayoutRejected(t *testing.T) {
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, ObjectLayoutFile), []byte("unknown"), 0600)
	if _, err := New(Config{Root: root}); err == nil {
		t.Fatal("unknown layout accepted")
	}
}

func TestLegacyLayoutRemainsDefaultAndIsNotMigrated(t *testing.T) {
	root := t.TempDir()
	s, err := New(Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("legacy payload")
	key := contentKey(payload)
	size := int64(len(payload))
	h, err := s.OpenPut(testGeneration, "chunk", key, &size)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Write(payload); err != nil {
		t.Fatal(err)
	}
	if _, err = h.Commit(key, key); err != nil {
		t.Fatal(err)
	}
	legacy := s.objectPath("chunk", testGeneration, key)
	s, err = New(Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if s.shallowLayout || s.objectPath("chunk", testGeneration, key) != legacy {
		t.Fatal("legacy layout changed")
	}
	if _, err = os.Stat(filepath.Join(root, ObjectLayoutFile)); !os.IsNotExist(err) {
		t.Fatal("opening store created a marker", err)
	}
	ok, data, err := s.Get(context.Background(), testGeneration, "chunk", key)
	if err != nil || !ok || !bytes.Equal(data, payload) {
		t.Fatal("legacy data changed", err)
	}
	// A running Store fixes its layout at open; external marker edits must not
	// silently redirect its writes. Editing live roots remains unsupported.
	if err = os.WriteFile(filepath.Join(root, ObjectLayoutFile), []byte(ShallowObjectLayout), 0600); err != nil {
		t.Fatal(err)
	}
	if s.objectPath("chunk", testGeneration, key) != legacy {
		t.Fatal("live layout toggled")
	}
}

func TestObjectLayoutMarkerRejectsSymlinkAndDirectory(t *testing.T) {
	for _, kind := range []string{"symlink", "directory"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			marker := filepath.Join(root, ObjectLayoutFile)
			if kind == "directory" {
				if err := os.Mkdir(marker, 0700); err != nil {
					t.Fatal(err)
				}
			} else {
				target := filepath.Join(t.TempDir(), "layout")
				if err := os.WriteFile(target, []byte(ShallowObjectLayout), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, marker); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := New(Config{Root: root}); err == nil {
				t.Fatal("nonregular marker accepted")
			}
		})
	}
}
