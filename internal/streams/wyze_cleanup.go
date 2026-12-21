package streams

import (
	"maps"
	"slices"
)

func streamSnapshot() map[string]*Stream {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	return maps.Clone(streams)
}

// An RTSP handler can still hold the old stream after the registry changes.
// Never wait on a network operation or a producer lock under streamsMu.
func deleteSource(name string) {
	streamsMu.Lock()
	s := streams[name]
	delete(streams, name)
	for _, alias := range streams {
		if s == alias {
			streamsMu.Unlock()
			return
		}
	}
	streamsMu.Unlock()
	if s != nil {
		s.retireWyze()
	}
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
		s.mu.Lock()
		defer s.mu.Unlock()
		p.stop()
	}()
}
