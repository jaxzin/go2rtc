package webrtc

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestKinesisMessageRecovery(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		ctx := context.Background()
		if bounded {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, zenithSignalingBudget)
			defer cancel()
		}
		bodies := []string{"", " \r\n", `{"messageType":"partial"`}
		if bounded {
			bodies = append(bodies, "!", `{"messageType":"stale","messagePayload":"%"}`)
		}
		bodies = append(bodies, `{"messageType":"SDP_ANSWER","messagePayload":"e30="}`, `{"messageType":"ICE_CANDIDATE","messagePayload":"e30="}`)
		next := func() (int, io.Reader, error) {
			if len(bodies) == 0 {
				return 0, nil, io.EOF
			}
			b := bodies[0]
			bodies = bodies[1:]
			return 1, strings.NewReader(b), nil
		}
		for _, want := range []string{"SDP_ANSWER", "ICE_CANDIDATE"} {
			res, err := readKinesisResponse(ctx, next)
			if err != nil || res.Type != want || string(res.Payload) != "{}" {
				t.Fatal("valid message lost after malformed data")
			}
		}
	}
}

func TestKinesisTerminalRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), zenithSignalingBudget)
	defer cancel()
	for _, end := range []error{io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe} {
		calls := 0
		_, err := readKinesisResponse(ctx, func() (int, io.Reader, error) {
			calls++
			if calls > 2 {
				t.Fatal("retried a failed transport")
			}
			if calls == 1 {
				return 1, strings.NewReader("{"), nil
			}
			return 0, nil, end
		})
		if !errors.Is(err, end) || calls != 2 {
			t.Fatal("lost terminal read error")
		}
	}
}

func TestKinesisUnboundedSyntaxError(t *testing.T) {
	calls := 0
	_, err := readKinesisResponse(context.Background(), func() (int, io.Reader, error) {
		calls++
		if calls > 1 {
			t.Fatal("unbounded client retried invalid JSON")
		}
		return 1, strings.NewReader("!"), nil
	})
	if err == nil {
		t.Fatal("unbounded client ignored syntax error")
	}
}

func TestKinesisEmptyMessagesCannotExtendDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	calls := 0
	_, err := readKinesisResponse(ctx, func() (int, io.Reader, error) {
		calls++
		if calls > 500 {
			t.Fatal("retried beyond original deadline")
		}
		time.Sleep(time.Millisecond)
		return 1, strings.NewReader(""), nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("empty messages defeated deadline")
	}
}
