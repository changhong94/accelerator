package tailzip

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
)

type layoutCountReader struct {
	*bytes.Reader
	calls int
	bytes int
}

func (r *layoutCountReader) ReadAt(p []byte, off int64) (int, error) {
	r.calls++
	n, err := r.Reader.ReadAt(p, off)
	r.bytes += n
	return n, err
}
func TestCanonicalLayoutsReadsFooterAndTailOnce(t *testing.T) {
	layouts := [][]string{{"runtime"}, {"image", "runtime"}, {"checkpoint", "runtime"}}
	for _, layout := range layouts {
		var entries []Entry
		for _, name := range layout {
			entries = append(entries, Entry{Name: name, Body: []byte(name + " body")})
		}
		tail, err := EncodeCanonical(entries)
		if err != nil {
			t.Fatal(err)
		}
		data := append(make([]byte, 123), tail...)
		r := &layoutCountReader{Reader: bytes.NewReader(data)}
		base, bodies, err := ReadCanonicalLayouts(context.Background(), r, uint64(len(data)), layouts, map[string]int{"image": 100, "checkpoint": 100, "runtime": 100})
		if err != nil || base != 123 || len(bodies) != len(layout) {
			t.Fatalf("%v: %d %v", layout, base, err)
		}
		if r.calls != 2 || r.bytes != 22+len(tail) {
			t.Fatalf("repeated metadata reads: %d calls, %d bytes", r.calls, r.bytes)
		}
		for _, entry := range entries {
			if !bytes.Equal(bodies[entry.Name], entry.Body) {
				t.Fatal("body differs")
			}
		}
		// Corrupt a body byte, keeping directory geometry intact: CRC still fails.
		data[123+30+len(layout[0])] ^= 1
		if _, _, err := ReadCanonicalLayouts(context.Background(), bytes.NewReader(data), uint64(len(data)), layouts, nil); err == nil {
			t.Fatal("accepted corrupt body")
		}
	}
}
func TestCanonicalLayoutsRejectsInvalidChoicesAndOrder(t *testing.T) {
	for _, entries := range [][]Entry{
		{{Name: "runtime", Body: []byte("x")}, {Name: "image", Body: []byte("y")}},
		{{Name: "unknown", Body: []byte("x")}, {Name: "runtime", Body: []byte("y")}},
	} {
		tail, err := EncodeCanonical(entries)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := ReadCanonicalLayouts(context.Background(), bytes.NewReader(tail), uint64(len(tail)), [][]string{{"image", "runtime"}}, nil); err == nil {
			t.Fatal("accepted unexpected layout")
		}
	}
	tail, err := EncodeCanonical([]Entry{{Name: "a", Body: []byte("x")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadCanonicalLayouts(context.Background(), bytes.NewReader(tail), uint64(len(tail)), [][]string{{"a"}, {"a"}}, nil); err == nil {
		t.Fatal("accepted ambiguous layouts")
	}
	// A truncated first central header must return an error, never panic.
	binary.LittleEndian.PutUint32(tail[len(tail)-22+16:], uint32(len(tail)-30))
	if _, _, err := ReadCanonicalLayouts(context.Background(), bytes.NewReader(tail), uint64(len(tail)), [][]string{{"a"}}, nil); err == nil {
		t.Fatal("accepted malformed geometry")
	}
}
