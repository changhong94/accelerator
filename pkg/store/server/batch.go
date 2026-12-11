package server

import (
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) GetMany(req *pb.GetManyRequest, stream pb.Store_GetManyServer) (resultErr error) {
	start := time.Now()
	var loadTime, sendTime, backendTime, backendMax time.Duration
	objects, bytes := 0, 0
	var prepareTime time.Duration
	preparedCount := 0
	var peakCharge uint64
	s.stats.inflight.Add(1)
	defer func() {
		s.stats.inflight.Add(-1)
		s.stats.getN.Add(1)
		s.stats.getHist.Record(time.Since(start))
		s.stats.getBytes.Add(uint64(bytes))
		if resultErr == nil {
			s.stats.getHits.Add(1)
		} else if status.Code(resultErr) != codes.NotFound {
			s.stats.errN.Add(1)
		}
		log.Printf("STORE_GET_MANY requested=%d completed=%d bytes=%d load_ns=%d send_ns=%d backend_sum_ns=%d backend_max_ns=%d total_ns=%d prepared_reads=%d prepare_ns=%d peak_charge=%d", len(req.Keys), objects, bytes, loadTime.Nanoseconds(), sendTime.Nanoseconds(), backendTime.Nanoseconds(), backendMax.Nanoseconds(), time.Since(start).Nanoseconds(), preparedCount, prepareTime.Nanoseconds(), peakCharge)
	}()
	if req.Partition != pb.Partition_PARTITION_CHUNK || len(req.Keys) == 0 || len(req.Keys) > store.MaxBatchKeys || len(req.MaxObjectBytes) != len(req.Keys) {
		return status.Error(codes.InvalidArgument, "batch requires chunk partition, bounded keys and per-object size limits")
	}
	keys := make([]store.ContentKey, len(req.Keys))
	for i, key := range req.Keys {
		if len(key) != len(keys[i]) || req.MaxObjectBytes[i] == 0 || req.MaxObjectBytes[i] > store.MaxBatchObjectBytes {
			return status.Error(codes.InvalidArgument, "invalid content key or object bound")
		}
		copy(keys[i][:], key)
	}
	// One generation scope, four readers, at most 64 KiB encoded payload or one
	// larger object. Size hints only reserve capacity; actual bytes are checked.
	// A byte-bounded window lets idle workers advance past a slow earlier read
	// without retaining an entire snapshot. Delivery still follows wire order.
	gens := s.generations()
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	type result struct {
		index    int
		found    bool
		data     []byte
		err      error
		elapsed  time.Duration
		reserved uint32
	}
	const slots = 32
	type job struct {
		index    int
		charge   uint32
		prepared store.PreparedRead
	}
	jobs := make(chan job, slots)
	held := make(map[int]store.PreparedRead)
	// Only the coordinator owns held. Workers finish before Close on all paths.
	defer func() {
		for _, h := range held {
			_ = h.Close()
		}
	}()
	preparer, canPrepare := s.backend.(store.PreparedGetter)
	canPrepare = canPrepare && os.Getenv("KUASAR_STORE_PREPARED_READS") == "1"
	completed := make(chan result, 4)
	var ready [slots]result
	var available [slots]bool
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case j := <-jobs:
					index := j.index
					if ctx.Err() != nil {
						return
					}
					begin := time.Now()
					var found bool
					var data []byte
					var err error
					if j.prepared != nil {
						found = true
						data, err = j.prepared.Read(ctx)
					} else {
						found, data, err = getAcrossGenerations(ctx, s.backend, gens, store.PartitionChunk, keys[index])
					}
					if len(data) > int(j.charge) {
						data = nil
						err = status.Error(codes.ResourceExhausted, "batch object exceeds declared bound")
					}
					r := result{index, found, data, err, time.Since(begin), j.charge}
					select {
					case completed <- r:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}
	defer func() { cancel(); wg.Wait() }()
	next, charge := 0, uint64(0)
	fill := func(consumed int) error {
		for next < len(keys) && next-consumed < slots {
			size := uint64(req.MaxObjectBytes[next])
			var handle store.PreparedRead
			if canPrepare {
				handle = held[next]
				if handle == nil {
					b := time.Now()
					for i := len(gens) - 1; i >= 0; i-- {
						found, h, err := preparer.PrepareGet(ctx, gens[i], store.PartitionChunk, keys[next], req.MaxObjectBytes[next])
						if errors.Is(err, store.ErrBatchUnsupported) {
							canPrepare = false
							break
						}
						if err != nil {
							if h != nil {
								_ = h.Close()
							}
							if errors.Is(err, store.ErrObjectTooLarge) {
								return status.Error(codes.ResourceExhausted, err.Error())
							}
							return status.Errorf(codes.Internal, "batch prepare: %v", err)
						}
						if found {
							if h == nil {
								return status.Error(codes.Internal, "nil prepared object")
							}
							if h.Size() > req.MaxObjectBytes[next] {
								_ = h.Close()
								return status.Error(codes.ResourceExhausted, "prepared object exceeds bound")
							}
							handle = h
							held[next] = h
							preparedCount++
							break
						}
						if h != nil {
							_ = h.Close()
							return status.Error(codes.Internal, "handle for missing object")
						}
					}
					prepareTime += time.Since(b)
					if canPrepare && handle == nil {
						return status.Errorf(codes.NotFound, "batch object %d missing", next)
					}
				}
				if handle != nil {
					size = uint64(handle.Size())
				}
			}
			if charge > 0 && charge+size > 64<<10 {
				break
			}
			select {
			case jobs <- job{next, uint32(size), handle}:
				charge += size
				peakCharge = max(peakCharge, charge)
				next++
			case <-ctx.Done():
				return status.FromContextError(ctx.Err()).Err()
			}
		}
		return nil
	}
	if err := fill(0); err != nil {
		return err
	}
	for index := range keys {
		beg := time.Now()
		for !available[index%slots] {
			select {
			case r := <-completed:
				// Reserve the untrusted size bound until Get has completed and
				// its actual size has passed validation. Retain only the actual
				// encoded payload charge while waiting for an earlier object.
				// This is budget reclamation, not an increase in concurrency or
				// the payload window, and delivery remains strictly ordered.
				if h := held[r.index]; h != nil {
					_ = h.Close()
					delete(held, r.index)
				}
				charge -= uint64(r.reserved)
				charge += uint64(len(r.data))
				ready[r.index%slots] = r
				available[r.index%slots] = true
				backendTime += r.elapsed
				backendMax = max(backendMax, r.elapsed)
				if err := fill(index); err != nil {
					return err
				}
			case <-ctx.Done():
				return status.FromContextError(ctx.Err()).Err()
			}
		}
		loadTime += time.Since(beg)
		r := ready[index%slots]
		ready[index%slots] = result{}
		available[index%slots] = false
		if r.err != nil {
			if status.Code(r.err) == codes.ResourceExhausted {
				return r.err
			}
			return status.Errorf(codes.Internal, "batch backend get: %v", r.err)
		}
		if !r.found {
			return status.Errorf(codes.NotFound, "batch object %d missing", index)
		}
		beg = time.Now()
		for off := 0; off < len(r.data) || off == 0; {
			end := min(off+sendFrameSize, len(r.data))
			if err := stream.Send(&pb.GetManyResponse{Index: uint32(index), Data: r.data[off:end], ObjectEnd: end == len(r.data)}); err != nil {
				return err
			}
			if end == len(r.data) {
				break
			}
			off = end
		}
		sendTime += time.Since(beg)
		objects++
		bytes += len(r.data)
		charge -= uint64(len(r.data))
		r.data = nil
		if err := fill(index + 1); err != nil {
			return err
		}
	}
	return nil
}
