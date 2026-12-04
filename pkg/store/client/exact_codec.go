package client

import (
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

// Preserve protobuf wire semantics and independent message ownership. Only the
// fragmented transport input's temporary representation changes. No pool or
// plaintext cache is retained, and borrowed transport bytes never escape.
// A strict sole-Data-field path avoids materialization; all other inputs use
// the standard protobuf parser.
type exactGetCodec struct{}

func (exactGetCodec) Name() string { return "proto" }
func (exactGetCodec) Marshal(v any) (mem.BufferSlice, error) {
	return encoding.GetCodecV2("proto").Marshal(v)
}
func (exactGetCodec) Unmarshal(data mem.BufferSlice, v any) error {
	reply, ok := v.(*pb.GetResponse)
	if !ok || len(data) <= 1 || data.Len() <= 32<<10 {
		return encoding.GetCodecV2("proto").Unmarshal(data, v)
	}
	// Fast path only for the complete, sole Data bytes field. Noncanonical
	// tags, unknown fields, repeats and malformed/truncated messages use the
	// standard parser below, preserving protobuf compatibility and errors.
	var prefix [11]byte
	count := 0
	for _, b := range data {
		count += copy(prefix[count:], b.ReadOnlyData())
		if count == len(prefix) {
			break
		}
	}
	if count > 0 && prefix[0] == 0x0a {
		size, n := protowire.ConsumeVarint(prefix[1:count])
		if n > 0 && size <= uint64(data.Len()) && uint64(1+n)+size == uint64(data.Len()) {
			out := make([]byte, int(size))
			skip := 1 + n
			written := 0
			for _, b := range data {
				bytes := b.ReadOnlyData()
				if skip >= len(bytes) {
					skip -= len(bytes)
					continue
				}
				written += copy(out[written:], bytes[skip:])
				skip = 0
			}
			reply.Reset()
			reply.Data = out
			return nil
		}
	}
	return encoding.GetCodecV2("proto").Unmarshal(data, v)
}
