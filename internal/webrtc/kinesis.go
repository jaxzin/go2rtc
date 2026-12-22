package webrtc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/gorilla/websocket"
	pion "github.com/pion/webrtc/v4"
)

type kinesisRequest struct {
	Action   string `json:"action"`
	ClientID string `json:"recipientClientId"`
	Payload  []byte `json:"messagePayload"`
}

func (k kinesisRequest) String() string {
	return fmt.Sprintf("action=%s, payload=%s", k.Action, k.Payload)
}

type kinesisResponse struct {
	Payload []byte `json:"messagePayload"`
	Type    string `json:"messageType"`
}

func (k kinesisResponse) String() string {
	return fmt.Sprintf("type=%s, payload=%s", k.Type, k.Payload)
}

func kinesisClient(
	rawURL string, query url.Values, format string,
	sdpOffer func(prod *webrtc.Conn, query url.Values) (any, error),
) (core.Producer, error) {
	return kinesisAttempt(context.Background(), rawURL, query, format, sdpOffer)
}

func kinesisAttempt(ctx context.Context,
	rawURL string, query url.Values, format string,
	sdpOffer func(prod *webrtc.Conn, query url.Values) (any, error),
) (core.Producer, error) {
	return kinesisWithAPI(ctx, rawURL, query, format, sdpOffer, webrtc.NewAPI)
}

func kinesisWithAPI(ctx context.Context,
	rawURL string, query url.Values, format string,
	sdpOffer func(prod *webrtc.Conn, query url.Values) (any, error),
	newAPI func() (*pion.API, error),
) (core.Producer, error) {
	// 1. Connect to signalign server
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
	if err != nil {
		return nil, err
	}

	// 2. Load ICEServers from query param (base64 json)
	conf := pion.Configuration{}

	if s := query.Get("ice_servers"); s != "" {
		conf.ICEServers, err = webrtc.UnmarshalICEServers([]byte(s))
		if err != nil {
			log.Warn().Err(err).Caller().Send()
		}
	}

	// close websocket when we ready return Producer or connection error
	defer conn.Close()
	// Cancel blocked socket reads and writes without attaching a lifetime
	// to the media peer. Only the Zenith caller supplies a deadline.
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()

	// 3. Create Peer Connection
	api, err := newAPI()
	if err != nil {
		return nil, err
	}

	pc, err := api.NewPeerConnection(conf)
	if err != nil {
		return nil, err
	}

	// Release the candidate callback even on offer failure. No callback
	// may share an error variable or write concurrently on the websocket.
	offered := make(chan struct{})
	release := sync.OnceFunc(func() { close(offered) })
	var writes sync.Mutex
	var finishOnce sync.Once
	result := make(chan error, 1)
	finish := func(e error) { finishOnce.Do(func() { result <- e }) }
	established := false
	defer func() {
		if !established {
			_ = conn.Close()
			release()
			_ = pc.Close()
		}
	}()

	req := kinesisRequest{
		ClientID: query.Get("client_id"),
	}

	prod := webrtc.NewConn(pc)
	prod.FormatName = format
	prod.Mode = core.ModeActiveProducer
	prod.Protocol = "ws"
	prod.URL = rawURL
	prod.Listen(func(msg any) {
		switch msg := msg.(type) {
		case *pion.ICECandidate:
			<-offered
			if ctx.Err() != nil {
				return
			}
			writes.Lock()
			defer writes.Unlock()
			req := kinesisRequest{ClientID: query.Get("client_id")}

			req.Action = "ICE_CANDIDATE"
			req.Payload, _ = json.Marshal(msg.ToJSON())
			if err := conn.WriteJSON(&req); err != nil {
				finish(err)
				return
			}

			log.Trace().Msgf("[webrtc] kinesis send: %s", req)

		case pion.PeerConnectionState:
			switch msg {
			case pion.PeerConnectionStateConnecting:
			case pion.PeerConnectionStateConnected:
				finish(nil)
			default:
				finish(errors.New("webrtc: " + msg.String()))
			}
		}
	})

	var payload any

	if sdpOffer == nil {
		medias := []*core.Media{
			{Kind: core.KindVideo, Direction: core.DirectionRecvonly},
			{Kind: core.KindAudio, Direction: core.DirectionRecvonly},
		}

		// 4. Create offer
		var offer string
		if offer, err = prod.CreateOffer(medias); err != nil {
			return nil, err
		}

		// 5. Send offer
		payload = pion.SessionDescription{
			Type: pion.SDPTypeOffer,
			SDP:  offer,
		}
	} else {
		if payload, err = sdpOffer(prod, query); err != nil {
			return nil, err
		}
	}

	req.Action = "SDP_OFFER"
	req.Payload, _ = json.Marshal(payload)
	if err = conn.WriteJSON(req); err != nil {
		return nil, err
	}

	log.Trace().Msgf("[webrtc] kinesis send: %s", req)

	release()

	go func() {
		for {
			res, err := readKinesisResponse(ctx, conn.NextReader)
			if err != nil {
				finish(err)
				return
			}
			log.Trace().Msgf("[webrtc] kinesis recv: %s", res)
			// A later answer or candidate can replace a malformed payload.
			switch res.Type {
			case "SDP_ANSWER":
				// 6. Get answer
				var sd pion.SessionDescription
				if err = json.Unmarshal(res.Payload, &sd); err != nil || sd.SDP == "" {
					continue
				}

				if err = prod.SetAnswer(sd.SDP); err != nil {
					continue
				}

			case "ICE_CANDIDATE":
				// 7. Continue to receiving candidates
				var ci pion.ICECandidateInit
				if err = json.Unmarshal(res.Payload, &ci); err != nil {
					continue
				}

				if err = prod.AddCandidate(ci.Candidate); err != nil {
					// Another ICE candidate may still work.
					continue
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err = <-result:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, err
		}
		established = true
		return prod, nil
	}
}

// NextReader reports transport failures, including sticky read errors from
// an interrupted message. Decode errors alone do not establish socket loss.
func readKinesisResponse(ctx context.Context, next func() (int, io.Reader, error)) (kinesisResponse, error) {
	_, bounded := ctx.Deadline()
	for {
		if err := ctx.Err(); err != nil {
			return kinesisResponse{}, err
		}
		_, r, err := next()
		if err != nil {
			return kinesisResponse{}, err
		}
		var res kinesisResponse
		if err := json.NewDecoder(r).Decode(&res); err != nil {
			// Empty and truncated messages occur on live Kinesis connections.
			// Only Zenith has a deadline to bound retries on other malformed JSON.
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || bounded {
				continue
			}
			return kinesisResponse{}, err
		}
		return res, nil
	}
}

type wyzeKVS struct {
	ClientId string          `json:"ClientId"`
	Cam      string          `json:"cam"`
	Result   string          `json:"result"`
	Servers  json.RawMessage `json:"servers"`
	URL      string          `json:"signalingUrl"`
}

const zenithSignalingBudget = 15 * time.Second

func wyzeClient(rawURL string) (core.Producer, error) {
	ctx := context.Background()
	if u, err := url.Parse(rawURL); err == nil && u.Path == "/internal/wyze/webrtc/zenith_sky_cam" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, zenithSignalingBudget)
		defer cancel()
	}
	prod, err := wyzeAttempt(ctx, rawURL)
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return prod, err
}

func wyzeAttempt(ctx context.Context, rawURL string) (core.Producer, error) {
	client := http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}

	var kvs wyzeKVS
	if err = json.Unmarshal(b, &kvs); err != nil {
		return nil, err
	}

	if kvs.Result != "ok" {
		return nil, errors.New("wyse: wrong result: " + kvs.Result)
	}

	query := url.Values{
		"client_id":   []string{kvs.ClientId},
		"ice_servers": []string{string(kvs.Servers)},
	}

	return kinesisAttempt(ctx, kvs.URL, query, "webrtc/wyze", nil)
}
