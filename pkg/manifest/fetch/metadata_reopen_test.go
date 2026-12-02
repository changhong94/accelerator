package fetch

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
 "time"

	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
)

func metadataFixture(t *testing.T, encrypted bool) (*tarFileStream, string, []byte) {
	t.Helper()
	body := bytes.Repeat([]byte("reopen-independent-authenticated-reader"), 8192)
	path := filepath.Join(t.TempDir(), "source.tar")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	codec, err := manifestcrypto.NewTarStreamCodec([32]byte{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	var wo []tarstream.WriteOption
	var ro []tarstream.ReadOption
	if encrypted {
		wo = append(wo, tarstream.WithCodec(codec, false))
		ro = append(ro, tarstream.WithCodec(codec, true))
	}
	scheme, digest, err := tarstream.WriteTo(context.Background(), f, "image", sparse.Dense(bytes.NewReader(body), uint64(len(body))), wo...)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	ro = append(ro, tarstream.WithExpectedDigest(scheme, digest))
	s, err := OpenTarStream(path, ro...)
	if err != nil {
		t.Fatal(err)
	}
	return s.(*tarFileStream), path, body
}
func TestMetadataReopenIndependentOwnership(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "encrypted"}[encrypted], func(t *testing.T) {
			s, _, body := metadataFixture(t, encrypted)
			fresh, err := s.ReopenMetadata()
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			if fresh.(*tarFileStream).f.Fd() == s.f.Fd() {
				t.Fatal("FD was reused")
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(body))
			if _, err = fresh.ReadAt(context.Background(), got, 0); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, body) {
				t.Fatal("new reader changed content")
			}
			if _, err = s.ReopenMetadata(); err == nil {
				t.Fatal("closed original accepted")
			}
		})
	}
}
func TestMetadataReopenRejectsDifferentFileVersion(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(map[bool]string{false: "in-place-with-restored-mtime", true: "new-inode"}[replace], func(t *testing.T) {
			s, path, _ := metadataFixture(t, true)
			defer s.Close()
			stamp, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			// Separate mutation from the original stat timestamp on coarse clocks.
 time.Sleep(2*time.Millisecond)
 b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if replace {
				if err = os.WriteFile(path+".new", b, stamp.Mode()); err != nil {
					t.Fatal(err)
				}
				if err = os.Rename(path+".new", path); err != nil {
					t.Fatal(err)
				}
			} else {
				b[len(b)/2] ^= 1
				if err = os.WriteFile(path, b, stamp.Mode()); err != nil {
					t.Fatal(err)
				}
			}
			if err = os.Chtimes(path, stamp.ModTime(), stamp.ModTime()); err != nil {
				t.Fatal(err)
			}
			if fresh, err := s.ReopenMetadata(); err == nil {
				fresh.Close()
				t.Fatal("changed carrier accepted")
			}
		})
	}
}
func TestMetadataReopenStillAuthenticatesPayload(t *testing.T) {
	s, path, _ := metadataFixture(t, true)
	defer s.Close()
	fresh, err := s.ReopenMetadata()
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	// Simulate a trusted-host contract violation AFTER the version check. The
	// rebound reader must still reject data that fails per-record authentication.
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, make([]byte, st.Size()), st.Mode()); err != nil {
		t.Fatal(err)
	}
	if _, err = fresh.ReadAt(context.Background(), make([]byte, 4096), 0); err == nil {
		t.Fatal("corrupted ciphertext accepted")
	}
}

type metadataCountingReader struct {
	io.ReaderAt
	reads int
}

func (r *metadataCountingReader) ReadAt(b []byte, off int64) (int, error) {
	r.reads++
	return r.ReaderAt.ReadAt(b, off)
}
func TestMetadataRebindDoesNotReadOrDecode(t *testing.T) {
	s, _, body := metadataFixture(t, true)
	defer s.Close()
	ra := &metadataCountingReader{ReaderAt: s.f}
	fresh, err := tarstream.RebindValidatedMetadata(s.Source, ra)
	if err != nil {
		t.Fatal(err)
	}
	if ra.reads != 0 {
		t.Fatalf("metadata was reread: %d", ra.reads)
	}
	got := make([]byte, len(body))
	if _, err = fresh.ReadAt(context.Background(), got, 0); err != nil {
		t.Fatal(err)
	}
	if ra.reads == 0 || !bytes.Equal(got, body) {
		t.Fatal("payload read did not use new access object")
	}
}

func TestDetachedMetadataReopensWithoutOwningOldFD(t *testing.T) {
	s, _, body := metadataFixture(t, true)
	if err := s.DetachMetadataAccess(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.f.Stat(); err == nil {
		t.Fatal("FD retained")
	}
	fresh, err := s.ReopenMetadata()
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(body))
	if _, err := fresh.ReadAt(context.Background(), got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatal("payload mismatch")
	}
	if _, err := s.ReopenMetadata(); err == nil {
		t.Fatal("closed metadata accepted")
	}
}
func TestDetachedMetadataRejectsReplacedOrMutatedSource(t *testing.T) {
	for _, replace := range []bool{false, true} {
		s, path, _ := metadataFixture(t, true)
		defer s.Close()
		if err := s.DetachMetadataAccess(); err != nil {
			t.Fatal(err)
		}
		st, _ := os.Stat(path)
 time.Sleep(2*time.Millisecond)
		b, _ := os.ReadFile(path)
		b[len(b)/2] ^= 1
		if replace {
			if err := os.WriteFile(path+".new", b, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path+".new", path); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := os.WriteFile(path, b, 0600); err != nil {
				t.Fatal(err)
			}
		}
		os.Chtimes(path, st.ModTime(), st.ModTime())
		if fresh, err := s.ReopenMetadata(); err == nil {
			fresh.Close()
			t.Fatal("changed source accepted")
		}
	}
}
