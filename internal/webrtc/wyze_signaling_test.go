package webrtc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWyzeSilentSignaling(t *testing.T) {
	if zenithSignalingBudget != 15*time.Second {
		t.Fatal("unexpected signaling budget")
	}
	offer := make(chan struct{})
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error("upgrade")
			return
		}
		defer ws.Close()
		defer close(closed)
		_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		var req kinesisRequest
		if ws.ReadJSON(&req) != nil || req.Action != "SDP_OFFER" {
			t.Error("expected offer")
			return
		}
		close(offer)
		// Read candidates without sending an answer.
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := kinesisAttempt(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), url.Values{}, "webrtc/wyze", nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("silent peer did not expire on deadline")
	}
	select {
	case <-offer:
	default:
		t.Fatal("never offered")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("signaling socket left open")
	}
}

func TestWyzeCanceledSetup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := wyzeAttempt(ctx, "http://example.invalid/internal/wyze/webrtc/zenith_sky_cam", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatal("setup did not propagate cancellation")
	}
}
