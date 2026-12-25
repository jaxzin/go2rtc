package streams

import "slices"

// Called under streamsMu for both replacement PUT and DELETE. Never
// wait on a producer, stream lock or network I/O in the registry.
func retireUnreferenced(old *Stream) {
	if old == nil || old.wyze == nil {
		return
	}
	for _, alias := range streams {
		if old == alias {
			return
		}
	}
	old.retireWyze()
}
func (s *Stream) retireWyze() {
	// Both stream and producer locks can be held by a last-reader shutdown
	// waiting for signaling. Tombstone immediately, then drain off the API path.
	p := s.wyze
	if p == nil || p.retired.Swap(true) {
		return
	}
	go func() {
		defer close(s.drained)
		s.mu.Lock()
		readers := slices.Clone(s.consumers)
		s.mu.Unlock()
		for _, reader := range readers {
			_ = reader.Stop()
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.stopLocked()
	}()
}
