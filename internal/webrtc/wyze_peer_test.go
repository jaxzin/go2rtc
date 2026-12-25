package webrtc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	rtc "github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/gorilla/websocket"
	pion "github.com/pion/webrtc/v4"
)

// Both peers use only loopback UDP. Neither has STUN or TURN servers.
func localWyzeAPI() (*pion.API, error) {
	return rtc.NewServerAPI("", "", &rtc.Filters{
		Loopback: true, IPs: []string{"127.0.0.1"}, Networks: []string{"udp4"},
	})
}

func TestWyzePeerAfterEmptyMessage(t *testing.T) {
	for _, name := range []string{"zenith", "other"} {
		t.Run(name, func(t *testing.T) {
			api, err := localWyzeAPI()
			if err != nil {
				t.Fatal("loopback API")
			}
			pc, err := api.NewPeerConnection(pion.Configuration{})
			if err != nil {
				t.Fatal("answer peer")
			}
			defer pc.Close()
			if _, err = pc.AddTrack(rtc.NewTrack("video")); err != nil {
				t.Fatal("video track")
			}
			candidate := make(chan pion.ICECandidateInit, 1)
			pc.OnICECandidate(func(c *pion.ICECandidate) {
				if c != nil {
					select {
					case candidate <- c.ToJSON():
					default:
					}
				}
			})
			sent := make(chan struct{})
			done := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer ws.Close()
				until := time.Now().Add(zenithSignalingBudget)
				_ = ws.SetReadDeadline(until)
				_ = ws.SetWriteDeadline(until)
				var req kinesisRequest
				var offer pion.SessionDescription
				if ws.ReadJSON(&req) != nil || req.Action != "SDP_OFFER" || json.Unmarshal(req.Payload, &offer) != nil || pc.SetRemoteDescription(offer) != nil {
					return
				}
				answer, err := pc.CreateAnswer(nil)
				if err != nil || pc.SetLocalDescription(answer) != nil {
					return
				}
				// Send the original answer before trickling the gathered candidate.
				send := func(kind string, value any) bool {
					b, err := json.Marshal(value)
					return err == nil && ws.WriteJSON(kinesisResponse{Type: kind, Payload: b}) == nil
				}
				if ws.WriteMessage(websocket.TextMessage, nil) != nil || !send("SDP_ANSWER", answer) {
					return
				}
				select {
				case c := <-candidate:
					if !send("ICE_CANDIDATE", c) {
						return
					}
				case <-time.After(5 * time.Second):
					return
				}
				close(sent)
				for {
					var in kinesisRequest
					if ws.ReadJSON(&in) != nil {
						return
					}
					var ice pion.ICECandidateInit
					if in.Action == "ICE_CANDIDATE" && json.Unmarshal(in.Payload, &ice) == nil {
						_ = pc.AddICECandidate(ice)
					}
				}
			}))
			defer server.Close()
			var ctx context.Context
			var cancel context.CancelFunc
			if name == "zenith" {
				ctx, cancel = context.WithTimeout(context.Background(), zenithSignalingBudget)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			// A test guard also bounds the caller with no production deadline.
			guard := time.AfterFunc(20*time.Second, cancel)
			defer guard.Stop()
			prod, err := kinesisWithAPI(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), url.Values{}, "webrtc/wyze", nil, localWyzeAPI)
			cancel()
			if err != nil {
				t.Fatal("loopback negotiation failed after empty message")
			}
			defer prod.Stop()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("signaling socket remained open")
			}
			select {
			case <-sent:
			default:
				t.Fatal("answer and candidate not sent")
			}
			c, ok := prod.(*rtc.Conn)
			if !ok {
				t.Fatal("missing media producer")
			}
			client, ok := c.Transport.(*pion.PeerConnection)
			if !ok || client.ConnectionState() != pion.PeerConnectionStateConnected {
				t.Fatal("established peer did not survive signaling cleanup")
			}
			for _, media := range prod.GetMedias() {
				if media.Kind == "video" && len(media.Codecs) > 0 {
					return
				}
			}
			t.Fatal("no negotiated video codec")
		})
	}
}
