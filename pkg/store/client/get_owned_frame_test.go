package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"testing"
)

func TestGetOwnsFirstFrameAcrossSubsequentRequests(t *testing.T) {
	c := startBufconnPair(t, 1, true)
	admission := testAdmission(t, c)
	var previous [][]byte
	var expected [][]byte
	for _, size := range []int{0, 4096, 65536, 3 << 20} {
		payload := bytes.Repeat([]byte{byte(size/4096 + 1)}, size)
		key := store.ContentKey(sha256.Sum256(payload))
		if _, err := c.Put(context.Background(), admission, store.PartitionChunk, key, payload); err != nil {
			t.Fatal(err)
		}
		found, data, err := c.Get(context.Background(), store.PartitionChunk, key)
		if err != nil || !found || !bytes.Equal(data, payload) {
			t.Fatalf("size=%d found=%v err=%v", size, found, err)
		}
		previous = append(previous, data)
		expected = append(expected, payload)
		for i := range previous {
			if !bytes.Equal(previous[i], expected[i]) {
				t.Fatalf("previous response %d changed", i)
			}
		}
	}
}
