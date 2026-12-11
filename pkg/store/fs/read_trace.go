package fs

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Opt-in diagnostics only. No payload, key material, extra read or cache hint
// is emitted. Keep the uninstrumented path free of clocks and logging locks.
var traceBufferedReads = os.Getenv("KUASAR_STORE_READ_TRACE") == "1"
var readTraceOnce sync.Once
var readTraceLog *log.Logger

func readBufferedFileTraced(path string) (data []byte, resultErr error) {
	readTraceOnce.Do(func() {
		readTraceLog = log.Default()
		if path := os.Getenv("KUASAR_STORE_READ_TRACE_FILE"); path != "" {
			f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
			if err == nil {
				readTraceLog = log.New(f, "", 0)
			}
		}
	})
	start := time.Now()
	var openTime, statTime, allocationTime, readTime, eofTime, closeTime time.Duration
	defer func() {
		end := time.Now()
		readTraceLog.Printf("STORE_FILE_READ start_ns=%d end_ns=%d object=%s bytes=%d open_ns=%d stat_ns=%d allocation_ns=%d read_ns=%d eof_ns=%d close_ns=%d total_ns=%d ok=%t", start.UnixNano(), end.UnixNano(), filepath.Base(path), len(data), openTime.Nanoseconds(), statTime.Nanoseconds(), allocationTime.Nanoseconds(), readTime.Nanoseconds(), eofTime.Nanoseconds(), closeTime.Nanoseconds(), end.Sub(start).Nanoseconds(), resultErr == nil)
	}()
	f, err := openReadNoFollow(path)
	openTime = time.Since(start)
	if err != nil {
		return nil, err
	}
	defer func() { b := time.Now(); _ = f.Close(); closeTime = time.Since(b) }()
	b := time.Now()
	info, err := f.Stat()
	statTime = time.Since(b)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("object is not a regular file (mode %s)", info.Mode())
	}
	if info.Size() < 0 || uint64(info.Size()) > uint64(int(^uint(0)>>1)) {
		return nil, fmt.Errorf("invalid object size %d", info.Size())
	}
	b = time.Now()
	data = make([]byte, int(info.Size()))
	allocationTime = time.Since(b)
	b = time.Now()
	_, err = io.ReadFull(f, data)
	readTime = time.Since(b)
	if err != nil {
		return nil, err
	}
	b = time.Now()
	var extra [1]byte
	n, err := f.Read(extra[:])
	eofTime = time.Since(b)
	if n != 0 || err != io.EOF {
		return nil, fmt.Errorf("object changed during read: extra=%d err=%v", n, err)
	}
	return data, nil
}
