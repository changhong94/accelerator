package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type sizedWindowBackend struct {
	*batchWindowBackend
	opened atomic.Int32
	closed atomic.Int32
}
type sizedWindowRead struct {
	b      *sizedWindowBackend
	key    store.ContentKey
	closed atomic.Bool
}

func (h *sizedWindowRead) Size() uint32 { return 4096 }
func (h *sizedWindowRead) Read(ctx context.Context) ([]byte, error) {
	_, p, err := h.b.Get(ctx, "G1", store.PartitionChunk, h.key)
	return p, err
}
func (h *sizedWindowRead) Close() error {
	if !h.closed.CompareAndSwap(false, true) {
		return errors.New("double close")
	}
	h.b.closed.Add(1)
	return nil
}
func (b *sizedWindowBackend) PrepareGet(ctx context.Context, _ store.Generation, _ store.Partition, k store.ContentKey, limit uint32) (bool, store.PreparedRead, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	if limit < 4096 {
		return false, nil, store.ErrObjectTooLarge
	}
	b.opened.Add(1)
	return true, &sizedWindowRead{b: b, key: k}, nil
}

// A 64 KiB upper bound used to admit only the first 4 KiB object. It cannot
// finish until object five starts. FD-size reservation makes progress with the
// same four readers and 64 KiB payload budget, without any body prefetch.
func TestGetManyPreparedReadsReleaseConservativeReservation(t *testing.T) {
	t.Setenv("KUASAR_STORE_PREPARED_READS", "1")
	b := &sizedWindowBackend{batchWindowBackend: &batchWindowBackend{fifth: make(chan struct{})}}
	cli, _ := startBufconnServer(t, Options{Backend: b})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req := &pb.GetManyRequest{Partition: pb.Partition_PARTITION_CHUNK}
	for i := 0; i < 40; i++ {
		k := make([]byte, 32)
		k[0] = byte(i)
		req.Keys = append(req.Keys, k)
		req.MaxObjectBytes = append(req.MaxObjectBytes, 64<<10)
	}
	out, err := cli.GetMany(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		r, err := out.Recv()
		if err != nil || r.Index != uint32(i) || !r.ObjectEnd || len(r.Data) != 4096 || r.Data[0] != byte(i) {
			t.Fatalf("item %d: %v", i, err)
		}
	}
	if _, err := out.Recv(); err != io.EOF {
		t.Fatal(err)
	}
	if b.peak.Load() > 4 || b.opened.Load() != b.closed.Load() {
		t.Fatalf("readers=%d opens=%d closes=%d", b.peak.Load(), b.opened.Load(), b.closed.Load())
	}
}

func TestGetManyPreparedReadsCancellationClosesPendingFDs(t *testing.T) {
	t.Setenv("KUASAR_STORE_PREPARED_READS", "1")
	b := &sizedWindowBackend{batchWindowBackend: &batchWindowBackend{fifth: make(chan struct{})}}
	cli, _ := startBufconnServer(t, Options{Backend: b})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	k := make([]byte, 32)
	out, err := cli.GetMany(ctx, &pb.GetManyRequest{Partition: pb.Partition_PARTITION_CHUNK, Keys: [][]byte{k}, MaxObjectBytes: []uint32{65536}})
	if err == nil {
		_, err = out.Recv()
	}
	if err == nil {
		t.Fatal("blocked read unexpectedly succeeded")
	}
	deadline := time.Now().Add(time.Second)
	for b.closed.Load() != b.opened.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if b.opened.Load() == 0 || b.closed.Load() != b.opened.Load() {
		t.Fatalf("FD leak: %d/%d", b.closed.Load(), b.opened.Load())
	}
}

func TestGetManyUsesOneGenerationScopeAndPreservesOrder(t *testing.T) {
	var scopes atomic.Int32
	cli, _ := startBufconnServer(t, Options{Backend: newFSStore(t, "G1"), VerifyKey: true, Generations: func() []store.Generation { scopes.Add(1); return []store.Generation{"G1"} }})
	req := &pb.GetManyRequest{Partition: pb.Partition_PARTITION_CHUNK}
	var want [][]byte
	for i := 0; i < 7; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, (i+1)*70000)
		k := store.ContentKey(sha256.Sum256(p))
		if _, e := streamPut(t, cli, req.Partition, k, p); e != nil {
			t.Fatal(e)
		}
		req.Keys = append(req.Keys, k[:])
		req.MaxObjectBytes = append(req.MaxObjectBytes, uint32(len(p)))
		want = append(want, p)
	}
	before := scopes.Load()
	out, e := cli.GetMany(context.Background(), req)
	if e != nil {
		t.Fatal(e)
	}
	var got bytes.Buffer
	index := 0
	for {
		r, e := out.Recv()
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		if int(r.Index) != index {
			t.Fatal("out of order")
		}
		got.Write(r.Data)
		if r.ObjectEnd {
			if !bytes.Equal(got.Bytes(), want[index]) {
				t.Fatal("payload mismatch")
			}
			index++
			got.Reset()
		}
	}
	if index != 7 || scopes.Load()-before != 1 {
		t.Fatalf("objects=%d scopes=%d", index, scopes.Load()-before)
	}
	for _, r := range []*pb.GetManyRequest{{Partition: pb.Partition_PARTITION_CHUNK}, {Partition: pb.Partition_PARTITION_CHUNK, Keys: [][]byte{{1}}}, {Partition: pb.Partition_PARTITION_MANIFEST, Keys: req.Keys}} {
		s, e := cli.GetMany(context.Background(), r)
		if e == nil {
			_, e = s.Recv()
		}
		if status.Code(e) != codes.InvalidArgument {
			t.Fatal(e)
		}
	}
	req.Keys = [][]byte{make([]byte, 32)}
	req.MaxObjectBytes = []uint32{1}
	s, e := cli.GetMany(context.Background(), req)
	if e == nil {
		_, e = s.Recv()
	}
	if status.Code(e) != codes.NotFound {
		t.Fatal(e)
	}
}

type batchWindowBackend struct {
	Backend
	fifth  chan struct{}
	active atomic.Int32
	peak   atomic.Int32
}

func (b *batchWindowBackend) Get(ctx context.Context, _ store.Generation, _ store.Partition, k store.ContentKey) (bool, []byte, error) {
	n := b.active.Add(1)
	defer b.active.Add(-1)
	for old := b.peak.Load(); n > old; old = b.peak.Load() {
		if b.peak.CompareAndSwap(old, n) {
			break
		}
	}
	if k[0] == 4 {
		close(b.fifth)
	}
	if k[0] == 0 {
		select {
		case <-b.fifth:
		case <-ctx.Done():
			return false, nil, ctx.Err()
		}
	}
	return true, bytes.Repeat([]byte{k[0]}, 4096), nil
}
func TestGetManyDoesNotStrandReadersBehindSlowFirstObject(t *testing.T) {
	testGetManyReaderProgress(t, 4096)
}

// Encoded payloads can be much smaller than their authenticated upper bounds.
// Four reservations fill 64 KiB, but three completed 4 KiB objects leave room
// for the fifth read even while the first is pending. No larger budget or extra
// worker is needed. A scheduler that releases credit only on ordered send stalls.
func TestGetManyReclaimsCompletedReadReservationBeforeOrderedSend(t *testing.T) {
	testGetManyReaderProgress(t, 16<<10)
}

func testGetManyReaderProgress(t *testing.T, bound uint32) {
	b := &batchWindowBackend{fifth: make(chan struct{})}
	cli, srv := startBufconnServer(t, Options{Backend: b})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req := &pb.GetManyRequest{Partition: pb.Partition_PARTITION_CHUNK}
	for i := 0; i < 40; i++ {
		k := make([]byte, 32)
		k[0] = byte(i)
		req.Keys = append(req.Keys, k)
		req.MaxObjectBytes = append(req.MaxObjectBytes, bound)
	}
	stream, e := cli.GetMany(ctx, req)
	if e != nil {
		t.Fatal(e)
	}
	n := 0
	for {
		r, e := stream.Recv()
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		if int(r.Index) != n || !r.ObjectEnd || len(r.Data) != 4096 || r.Data[0] != byte(n) {
			t.Fatal("invalid ordered payload")
		}
		n++
	}
	if n != 40 || b.peak.Load() > 4 {
		t.Fatalf("objects=%d active=%d", n, b.peak.Load())
	}
	st := srv.Stats()
	if st.GetN != 1 || st.GetHits != 1 || st.GetBytes != 40*4096 {
		t.Fatalf("batch RPC counters inconsistent: %+v", st)
	}
	// A dishonest bound must fail, not exceed the reserved window silently.
	req.Keys = req.Keys[1:2]
	req.MaxObjectBytes = []uint32{1}
	stream, e = cli.GetMany(ctx, req)
	if e == nil {
		_, e = stream.Recv()
	}
	if status.Code(e) != codes.ResourceExhausted {
		t.Fatal(e)
	}
}
