package fs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

func TestPreparedReadPinsFileAndEnforcesExactSize(t *testing.T) {
	for _, mode := range []string{"normal", "replace", "grow", "truncate", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := newTestStore(t)
			data := []byte("authenticated payload")
			key := contentKey(data)
			writeObject(t, s, "G1", store.PartitionChunk, key, data, int64Pointer(int64(len(data))), true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			found, h, err := s.PrepareGet(ctx, "G1", store.PartitionChunk, key, 4096)
			if err != nil || !found || h.Size() != uint32(len(data)) {
				t.Fatalf("prepare: %v %v", found, err)
			}
			defer h.Close()
			path := s.objectPath(store.PartitionChunk, "G1", key)
			switch mode {
			case "replace":
				if err := os.Rename(path, path+".old"); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("different pathname target"), 0600); err != nil {
					t.Fatal(err)
				}
			case "grow":
				f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
				if err != nil {
					t.Fatal(err)
				}
				_, err = f.Write([]byte("extra"))
				f.Close()
				if err != nil {
					t.Fatal(err)
				}
			case "truncate":
				if err := os.Truncate(path, 1); err != nil {
					t.Fatal(err)
				}
			case "cancel":
				cancel()
			}
			got, err := h.Read(ctx)
			if mode == "normal" || mode == "replace" {
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("read: %q %v", got, err)
				}
			} else if err == nil || got != nil {
				t.Fatalf("mutation/cancellation accepted: %q %v", got, err)
			}
		})
	}
}

func TestPreparedReadRejectsOversizeSymlinkAndMiss(t *testing.T) {
	s, _ := newTestStore(t)
	data := []byte("some chunk")
	key := contentKey(data)
	writeObject(t, s, "G1", store.PartitionChunk, key, data, int64Pointer(int64(len(data))), true)
	if _, h, err := s.PrepareGet(context.Background(), "G1", store.PartitionChunk, key, 1); h != nil || !errors.Is(err, store.ErrObjectTooLarge) {
		t.Fatalf("oversize: %v %v", h, err)
	}
	if found, h, err := s.PrepareGet(context.Background(), "G2", store.PartitionChunk, key, 100); found || h != nil || err != nil {
		t.Fatalf("miss: %v %v", found, err)
	}
	path := s.objectPath(store.PartitionChunk, "G1", key)
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path+".old", path); err != nil {
		t.Fatal(err)
	}
	if found, h, err := s.PrepareGet(context.Background(), "G1", store.PartitionChunk, key, 100); found || h != nil || err == nil {
		t.Fatalf("symlink accepted: %v %v", found, err)
	}
}
