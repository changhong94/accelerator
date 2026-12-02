package fetch

import (
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"io"
	"os"
	"syscall"
)

// ReopenMetadata uses the authenticated cached layout with an independently
// opened FD. Both old and new FD versions must match the original open stamp.
// This inherits the immutable-published-file/trusted-host model; it is not a
// defense against a privileged writer that mutates an inode after validation.
func (s *tarFileStream) ReopenMetadata() (Stream, error) {
	if s.metadataClosed {
		return nil, fmt.Errorf("metadata owner closed")
	}
	matches := func(info os.FileInfo) bool {
		if info == nil || s.carrierInfo == nil || !info.Mode().IsRegular() || !os.SameFile(s.carrierInfo, info) || info.Size() != s.carrierInfo.Size() || info.Mode() != s.carrierInfo.Mode() || !info.ModTime().Equal(s.carrierInfo.ModTime()) {
			return false
		}
		a, aok := info.Sys().(*syscall.Stat_t)
		b, bok := s.carrierInfo.Sys().(*syscall.Stat_t)
		return aok && bok && a.Ctim == b.Ctim
	}
	if !s.metadataDetached {
		old, err := s.f.Stat()
		if err != nil {
			return nil, err
		}
		if !matches(old) {
			return nil, fmt.Errorf("cached carrier changed")
		}
	}
	f, err := os.Open(s.f.Name())
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !matches(info) {
		f.Close()
		return nil, fmt.Errorf("reopened carrier version mismatch")
	}
	src, err := tarstream.RebindValidatedMetadata(s.Source, f)
	if err != nil {
		f.Close()
		return nil, err
	}
	result := &tarFileStream{Source: src, f: f, physicalSize: info.Size(), carrierInfo: info, digestScheme: s.digestScheme, digest: s.digest}
	if closer, ok := src.(io.Closer); ok {
		result.sourceCloser = closer
	}
	
	return result, nil
}

// DetachMetadataAccess releases an unborrowed carrier FD after preparation has
// joined. Only the immutable authenticated layout and original version stamp
// survive. Callers MUST own the source exclusively and join all payload users.
// ReopenMetadata still checks inode, ctime, size and mode before using the layout.
func (s *tarFileStream) DetachMetadataAccess() error {
	if s.metadataClosed {
		return fmt.Errorf("metadata owner closed")
	}
	if s.metadataDetached {
		return nil
	}
	if err := s.f.Close(); err != nil {
		return err
	}
	s.metadataDetached = true
	return nil
}
