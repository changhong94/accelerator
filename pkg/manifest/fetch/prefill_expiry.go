package fetch

import "time"

// ExpireSourcePrefillAfterReady drops only unclaimed ciphertext. A reader
// removes a blob under the same mutex before taking ownership, so expiry never
// releases a blob in use. Close cancels the timer and drains the same map.
// This is source-cache cleanup, not guest memory reclamation or an mlock.
func ExpireSourcePrefillAfterReady(stream Stream, delay time.Duration, logf func(string, ...any)) {
	s, ok := stream.(*manifestStream)
	if !ok {
		return
	}
	s.prefillMu.Lock()
	defer s.prefillMu.Unlock()
	if s.prefillClosed || s.prefillReady || (len(s.prefilled) == 0 && !s.prefillStarted) {
		return
	}
	s.prefillReady = true
	ready := time.Now()
	s.prefillExpiry = time.AfterFunc(delay, func() {
		var bytes, count int
		s.prefillMu.Lock()
		s.prefillExpired = true
		for _, b := range s.prefilled {
			bytes += len(b.Bytes())
			count++
			b.Release()
		}
		s.prefilled = nil
		s.prefillMu.Unlock()
		if logf != nil {
			logf("source prefill expired ready_ns=%d elapsed_ns=%d released_chunks=%d released_bytes=%d", ready.UnixNano(), time.Since(ready).Nanoseconds(), count, bytes)
		}
	})
	if logf != nil {
		logf("source prefill expiry armed ready_ns=%d delay_ns=%d remaining_chunks=%d", ready.UnixNano(), delay.Nanoseconds(), len(s.prefilled))
	}
}
