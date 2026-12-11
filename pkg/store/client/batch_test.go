package client

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type scriptedBatchServer struct {
	pb.UnimplementedStoreServer
	serve func(*pb.GetManyRequest, grpc.ServerStreamingServer[pb.GetManyResponse]) error
}

func (s *scriptedBatchServer) GetMany(r *pb.GetManyRequest, o grpc.ServerStreamingServer[pb.GetManyResponse]) error {
	return s.serve(r, o)
}
func batchClient(t *testing.T, f func(*pb.GetManyRequest, grpc.ServerStreamingServer[pb.GetManyResponse]) error) *Client {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	s := grpc.NewServer()
	pb.RegisterStoreServer(s, &scriptedBatchServer{serve: f})
	go s.Serve(l)
	c, e := New(l.Addr().String(), 1, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { c.Close(); s.Stop(); l.Close() })
	return c
}
func TestGetManyChecksOrderFramingAndTerminalStatus(t *testing.T) {
	for _, tc := range []struct {
		name            string
		frames          []*pb.GetManyResponse
		terminal        error
		ok, unsupported bool
	}{
		{"success", []*pb.GetManyResponse{{Index: 0, Data: []byte("a")}, {Index: 0, Data: []byte("b"), ObjectEnd: true}, {Index: 1, Data: []byte("c"), ObjectEnd: true}}, nil, true, false},
		{"missing_object", []*pb.GetManyResponse{{Index: 0, Data: []byte("ab"), ObjectEnd: true}}, nil, false, false},
		{"partial_object", []*pb.GetManyResponse{{Index: 0, Data: []byte("a")}}, nil, false, false},
		{"wrong_index", []*pb.GetManyResponse{{Index: 1, Data: []byte("c"), ObjectEnd: true}}, nil, false, false},
		{"duplicate", []*pb.GetManyResponse{{Index: 0, ObjectEnd: true}, {Index: 0, ObjectEnd: true}}, nil, false, false},
		{"empty_frame", []*pb.GetManyResponse{{Index: 0}}, nil, false, false},
		{"oversize_frame", []*pb.GetManyResponse{{Index: 0, Data: make([]byte, frameSize+1), ObjectEnd: true}}, nil, false, false},
		{"late_failure", []*pb.GetManyResponse{{Index: 0, ObjectEnd: true}, {Index: 1, ObjectEnd: true}}, status.Error(codes.Unavailable, "late failure"), false, false},
		{"late_unsupported", []*pb.GetManyResponse{{Index: 0, ObjectEnd: true}}, status.Error(codes.Unimplemented, "late"), false, false},
		{"old_server", nil, status.Error(codes.Unimplemented, "old"), false, true},
		{"not_found", nil, status.Error(codes.NotFound, "missing"), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := batchClient(t, func(req *pb.GetManyRequest, out grpc.ServerStreamingServer[pb.GetManyResponse]) error {
				if len(req.Keys) != 2 {
					return status.Error(codes.InvalidArgument, "key count")
				}
				for _, m := range tc.frames {
					if e := out.Send(m); e != nil {
						return e
					}
				}
				return tc.terminal
			})
			var got bytes.Buffer
			e := c.GetMany(context.Background(), store.PartitionChunk, batchKeys(2), func(_ int, p []byte) error { got.Write(p); return nil })
			if (e == nil) != tc.ok || errors.Is(e, store.ErrBatchUnsupported) != tc.unsupported {
				t.Fatalf("error=%v", e)
			}
			if tc.ok && got.String() != "abc" {
				t.Fatal(got.String())
			}
		})
	}
}
func TestGetManyCancellationAndConsumerFailure(t *testing.T) {
	c := batchClient(t, func(req *pb.GetManyRequest, out grpc.ServerStreamingServer[pb.GetManyResponse]) error {
		return out.Send(&pb.GetManyResponse{Index: 0, Data: []byte("x"), ObjectEnd: true})
	})
	want := errors.New("consumer rejected authenticated data")
	if e := c.GetMany(context.Background(), store.PartitionChunk, batchKeys(1), func(int, []byte) error { return want }); !errors.Is(e, want) {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e := c.GetMany(ctx, store.PartitionChunk, batchKeys(1), func(int, []byte) error { t.Fatal("cancelled callback"); return nil }); e == nil {
		t.Fatal("accepted cancellation")
	}
}

func batchKeys(n int) []store.BatchKey {
	k := make([]store.BatchKey, n)
	for i := range k {
		k[i].MaxBytes = store.MaxBatchObjectBytes
	}
	return k
}
