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
