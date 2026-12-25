package streams

import (
	"bytes"
	"errors"
	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"

	"testing"
	"time"
)

func TestWyzeLastAliasRetiresBlockedProducer(t *testing.T) {
	s := NewStream("webrtc:http://example.invalid/internal/wyze/webrtc/zenith_sky_cam#format=wyze")
	p := s.producers[0]
	streamsMu.Lock()
	streams["wyze-test-a"], streams["wyze-test-b"] = s, s
	streamsMu.Unlock()
	Delete("wyze-test-a")
	if Get("wyze-test-a") != nil || Get("wyze-test-b") != s || p.retired.Load() {
		t.Fatal("removed the remaining alias")
	}
	p.mu.Lock()
	done := make(chan struct{})
	go func() { Delete("wyze-test-b"); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		p.mu.Unlock()
		t.Fatal("DELETE waited for a dial")
	}
	p.mu.Unlock()
	if !p.retired.Load() || p.Dial() == nil {
		t.Fatal("stale reader could redial")
	}
	if Get("wyze-test-b") != nil {
		t.Fatal("stale registration")
	}
}
func TestWyzePreservesOtherSources(t *testing.T) {
	for _, source := range []string{"", "rtsp://example.invalid/other", "webrtc:other#format=kinesis"} {
		s := NewStream(source)
		s.retireWyze()
		if s.producers[0].retired.Load() {
			t.Fatal("retired a different transport")
		}
	}
}

func TestWyzeDeleteThenReplace(t *testing.T) {
	old := app.ConfigPath
	defer func() { app.ConfigPath = old }()
	app.ConfigPath = filepath.Join(t.TempDir(), "rtc.yaml")
	if err := os.WriteFile(app.ConfigPath, []byte("streams:\n  tempwyze: webrtc:mock\n"), 0600); err != nil {
		t.Fatal(err)
	}
	HandleFunc("fixturewyze", func(string) (core.Producer, error) { return nil, nil })
	defer delete(handlers, "fixturewyze")
	s := NewStream("webrtc:mock/internal/wyze/webrtc/zenith_sky_cam#format=wyze")
	streamsMu.Lock()
	streams["tempwyze"] = s
	streamsMu.Unlock()
	defer Delete("tempwyze")
	s.mu.Lock()
	done := make(chan bool, 1)
	go func() {
		w := httptest.NewRecorder()
		apiStreams(w, httptest.NewRequest(http.MethodDelete, "/api/streams?src=tempwyze", nil))
		ok := w.Code == http.StatusOK && Get("tempwyze") == nil && s.wyze.retired.Load()
		w = httptest.NewRecorder()
		apiStreams(w, httptest.NewRequest(http.MethodPut, "/api/streams?name=tempwyze&src=fixturewyze:replacement", nil))
		done <- ok && w.Code == http.StatusOK
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Error("DELETE or replacement PUT failed")
		}
	case <-time.After(time.Second):
		s.mu.Unlock()
		<-done
		t.Fatal("DELETE/PUT waited on a stale stream")
	}
	s.mu.Unlock()
	// Wait for detached cleanup, then check both persistence and the registry.
	select {
	case <-s.drained:
	case <-time.After(time.Second):
		t.Fatal("old stream never stopped")
	}
	live := Get("tempwyze")
	b, err := os.ReadFile(app.ConfigPath)
	if err != nil || live == nil || live == s || live.Sources()[0] != "fixturewyze:replacement" || !bytes.Contains(b, []byte("fixturewyze:replacement")) {
		t.Fatal("retirement removed the replacement")
	}
}

func TestWyzeWaitingReadersShareFailure(t *testing.T) {
	old, registered := handlers["webrtc"]
	defer func() {
		if registered {
			handlers["webrtc"] = old
		} else {
			delete(handlers, "webrtc")
		}
	}()
	calls := 0
	HandleFunc("webrtc", func(string) (core.Producer, error) { calls++; return nil, errors.New("fake timeout") })
	p := NewProducer("webrtc:http://example.invalid/internal/wyze/webrtc/zenith_sky_cam#format=wyze")
	waiting := p.failedDials.Load()
	if p.Dial() == nil || p.dialAfter(waiting) == nil || calls != 1 {
		t.Fatal("queued reader redialed")
	}
	if p.Dial() == nil || calls != 2 {
		t.Fatal("fresh reader did not redial")
	}
	p.state = stateStart
	p.state = stateReconnect
	if p.Dial() == nil || calls != 2 {
		t.Fatal("dead peer was offered during backoff")
	}
	p.stopUnused()
	if p.state != stateNone {
		t.Fatal("stopped producer kept stale failure")
	}
}

func TestWyzeDeleteDuringReconnectAndLastReader(t *testing.T) {
	old, ok := handlers["webrtc"]
	defer func() {
		if ok {
			handlers["webrtc"] = old
		} else {
			delete(handlers, "webrtc")
		}
	}()
	entered, release := make(chan struct{}), make(chan struct{})
	HandleFunc("webrtc", func(string) (core.Producer, error) {
		close(entered)
		<-release
		return nil, errors.New("blocked attempt")
	})
	s := NewStream("webrtc:mock/internal/wyze/webrtc/zenith_sky_cam#format=wyze")
	p := s.producers[0]
	p.state = stateStart
	streamsMu.Lock()
	streams["blocked-zenith"] = s
	streamsMu.Unlock()
	defer Delete("blocked-zenith")
	dialDone, lastDone, removed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { p.reconnect(0, 0); close(dialDone) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("mock was never dialed")
	}
	go func() { s.stopProducers(); close(lastDone) }()
	select {
	case <-lastDone:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("reader waited on reconnect")
	}
	go func() { Delete("blocked-zenith"); close(removed) }()
	select {
	case <-removed:
		if !p.retired.Load() || Get("blocked-zenith") != nil {
			t.Error("entry is still available")
		}
	case <-time.After(time.Second):
		t.Error("DELETE waited for producer or stream mutex")
	}
	close(release)
	for _, done := range []chan struct{}{dialDone, lastDone, removed} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("shutdown deadlock")
		}
	}
}

func TestWyzeReplacementWithoutDelete(t *testing.T) {
	HandleFunc("fixtureput", func(string) (core.Producer, error) { return nil, nil })
	defer delete(handlers, "fixtureput")
	old := NewStream("webrtc:mock/internal/wyze/webrtc/zenith_sky_cam#format=wyze#profile=hd")
	streamsMu.Lock()
	streams["replace-test"] = old
	streamsMu.Unlock()
	defer Delete("replace-test")
	replacement, err := New("replace-test", "fixtureput:replacement")
	if err != nil || Get("replace-test") != replacement || !old.wyze.retired.Load() {
		t.Fatal("old stream was not retired")
	}
	select {
	case <-old.drained:
	case <-time.After(time.Second):
		t.Fatal("old producer did not stop")
	}
}
