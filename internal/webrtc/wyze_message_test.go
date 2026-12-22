package webrtc

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	rtc "github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/gorilla/websocket"
)

// This test file also builds against the uncorrected #50 source. The server
// sends a distinct close code so an early decoder error cannot look like a
// successful read of the next message. No media peer or external ICE server.
func TestWyzeOfferSurvivesEmptyMessage(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bounded bool
	}{{"zenith", true}, {"other", false}} {
		t.Run(tc.name, func(t *testing.T) {
			const end = 4012
			done := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error("upgrade failed")
					return
				}
				defer ws.Close()
				deadline := time.Now().Add(5 * time.Second)
				_ = ws.SetReadDeadline(deadline)
				_ = ws.SetWriteDeadline(deadline)
				var offer kinesisRequest
				if ws.ReadJSON(&offer) != nil || offer.Action != "SDP_OFFER" {
					t.Error("missing offer")
					return
				}
				messages := [][]byte{nil, []byte(" \r\n"), []byte("{")}
				if tc.bounded {
					messages = append(messages, []byte("!"))
				}
				for _, body := range messages {
					if ws.WriteMessage(websocket.TextMessage, body) != nil {
						return
					}
				}
				for _, kind := range []string{"SDP_ANSWER", "ICE_CANDIDATE"} {
					if ws.WriteJSON(kinesisResponse{Type: kind, Payload: []byte("{")}) != nil {
						return
					}
				}
				if ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(end, ""), deadline) != nil {
					return
				}
				// Drain any outstanding candidate writes until the client confirms close.
				for {
					if _, _, err := ws.ReadMessage(); err != nil {
						return
					}
				}
			}))
			defer server.Close()
			var ctx context.Context
			var cancel context.CancelFunc
			if tc.bounded {
				ctx, cancel = context.WithTimeout(context.Background(), 4*time.Second)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			timer := time.AfterFunc(6*time.Second, cancel)
			defer timer.Stop()
			// Avoid ICE writes racing the peer close. The real offer path is
			// exercised separately by TestWyzeSilentSignaling.
			offer := func(*rtc.Conn, url.Values) (any, error) { return struct{}{}, nil }
			_, err := kinesisAttempt(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), url.Values{}, "webrtc/wyze", offer)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("server did not observe cleanup")
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal("empty message terminated a live signaling socket")
			}
			if !websocket.IsCloseError(err, end) {
				t.Fatal("did not reach the peer close after recoverable messages")
			}
		})
	}
}
