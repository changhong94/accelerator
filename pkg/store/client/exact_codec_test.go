package client

import (
	"bytes"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
)

func TestExactGetCodec(t *testing.T) {
	payload := bytes.Repeat([]byte{0x55}, 60000)
	wire, _ := proto.Marshal(&pb.GetResponse{Data: payload})
	for _, n := range []int{1, 2, 3, 7, 16384, 60004} {
		var input mem.BufferSlice
		for off := 0; off < len(wire); {
			end := off + n
			if end > len(wire) {
				end = len(wire)
			}
			input = append(input, mem.SliceBuffer(wire[off:end]))
			off = end
		}
		var a, b pb.GetResponse
		if err := (exactGetCodec{}).Unmarshal(input, &a); err != nil {
			t.Fatal(err)
		}
		if err := encoding.GetCodecV2("proto").Unmarshal(input, &b); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(&a, &b) {
			t.Fatal("different parsed message")
		}
		a.Data[0] = 0x33
		if wire[4] == 0x33 {
			t.Fatal("aliased wire")
		}
	}
	for _, wire := range [][]byte{{0x0a, 0x80}, {0x0a, 10, 1, 2}, {0xff}, {0x0a, 1, 1, 0x0a, 1, 2}, {0x10, 0x01, 0x0a, 1, 2}} {
		input := mem.BufferSlice{}
		for _, v := range wire {
			input = append(input, mem.SliceBuffer([]byte{v}))
		}
		var a, b pb.GetResponse
		ea := (exactGetCodec{}).Unmarshal(input, &a)
		eb := encoding.GetCodecV2("proto").Unmarshal(input, &b)
		if (ea == nil) != (eb == nil) || (ea == nil && !proto.Equal(&a, &b)) {
			t.Fatal("parser mismatch")
		}
	}
}
func BenchmarkExactGetCodec(b *testing.B) {
	wire, _ := proto.Marshal(&pb.GetResponse{Data: bytes.Repeat([]byte{0x55}, 60000)})
	var input mem.BufferSlice
	for off := 0; off < len(wire); {
		end := off + 16384
		if end > len(wire) {
			end = len(wire)
		}
		input = append(input, mem.SliceBuffer(wire[off:end]))
		off = end
	}
	for _, mode := range []string{"default", "exact"} {
		b.Run(mode, func(b *testing.B) {
			codec := encoding.GetCodecV2("proto")
			if mode == "exact" {
				codec = exactGetCodec{}
			}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var out pb.GetResponse
				if e := codec.Unmarshal(input, &out); e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}
func FuzzExactGetCodec(f *testing.F) {
	for _, s := range [][]byte{nil, {0x0a, 1, 1}, {0x0a, 0x81, 0, 1}, {0x0a, 0}, {0x0a, 1, 1, 0x10, 1}, {0x0a, 1, 1, 0x0a, 1, 2}, {0xff}} {
		f.Add(s, uint8(1))
	}
	large, err := proto.Marshal(&pb.GetResponse{Data: bytes.Repeat([]byte{0x55}, 60000)})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(large, uint8(127))
	f.Add(append(append([]byte{}, large...), 0x10, 0x01), uint8(127))
	f.Add(append(append([]byte{}, large...), 0x0a, 0x01, 0x02), uint8(127))
	f.Add(large[:len(large)-1], uint8(127))
	f.Fuzz(func(t *testing.T, wire []byte, step uint8) {
		n := int(step) + 1
		var input mem.BufferSlice
		for off := 0; off < len(wire); {
			end := off + n
			if end > len(wire) {
				end = len(wire)
			}
			input = append(input, mem.SliceBuffer(wire[off:end]))
			off = end
		}
		a := pb.GetResponse{Data: []byte{4}}
		b := pb.GetResponse{Data: []byte{4}}
		ea := (exactGetCodec{}).Unmarshal(input, &a)
		eb := encoding.GetCodecV2("proto").Unmarshal(input, &b)
		if (ea == nil) != (eb == nil) || (ea == nil && !proto.Equal(&a, &b)) {
			t.Fatal("parser mismatch")
		}
	})
}
