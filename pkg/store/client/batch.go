package client

import (
	"context"
	"fmt"
	"io"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (c *Client) GetMany(ctx context.Context, partition store.Partition, keys []store.BatchKey, consume func(int, []byte) error) error {
	if partition != store.PartitionChunk || len(keys) == 0 || len(keys) > store.MaxBatchKeys || consume == nil {
		return fmt.Errorf("store: invalid batch request")
	}
	ctx, cancelAttempt := context.WithCancel(ctx)
	defer cancelAttempt()
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	request := &pb.GetManyRequest{Partition: pb.Partition_PARTITION_CHUNK, Keys: make([][]byte, len(keys)), MaxObjectBytes: make([]uint32, len(keys))}
	for i := range keys {
		if keys[i].MaxBytes == 0 || keys[i].MaxBytes > store.MaxBatchObjectBytes {
			return fmt.Errorf("store: invalid batch object bound")
		}
		request.Keys[i] = keys[i].Key[:]
		request.MaxObjectBytes[i] = keys[i].MaxBytes
	}
	stream, err := c.pickStub().GetMany(ctx, request)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return store.ErrBatchUnsupported
		}
		return fmt.Errorf("store: batch open: %w", err)
	}
	index := 0
	var data []byte
	seen := false
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			if index != len(keys) || len(data) != 0 {
				return fmt.Errorf("store: incomplete batch: %w", io.ErrUnexpectedEOF)
			}
			return nil
		}
		if err != nil {
			if !seen && status.Code(err) == codes.Unimplemented {
				return store.ErrBatchUnsupported
			}
			return fmt.Errorf("store: batch recv: %w", err)
		}
		seen = true
		if index >= len(keys) || msg.Index != uint32(index) {
			return fmt.Errorf("store: batch index %d, expected %d", msg.Index, index)
		}
		if len(msg.Data) > frameSize || len(msg.Data) > int(keys[index].MaxBytes)-len(data) {
			return fmt.Errorf("store: batch response exceeds byte limit")
		}
		if len(msg.Data) == 0 && !msg.ObjectEnd {
			return fmt.Errorf("store: empty unterminated batch frame")
		}
		if data == nil {
			data = msg.Data
		} else {
			data = append(data, msg.Data...)
		}
		if msg.ObjectEnd {
			if err := consume(index, data); err != nil {
				return err
			}
			data = nil
			index++
		}
	}
}
