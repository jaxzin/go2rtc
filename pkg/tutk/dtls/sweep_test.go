package dtls

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestSweepCC51 runs a sweep against a local fake camera that answers the CC51
// discovery frame on one port only.
func TestSweepCC51(t *testing.T) {
	cam, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer cam.Close()

	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, err := cam.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if n < packetSizeCC51 || string(buf[:2]) != magicCC51 {
				continue // the IOTC frame gets no answer
			}
			res := make([]byte, packetSizeCC51)
			copy(res, magicCC51)
			binary.LittleEndian.PutUint16(res[4:], cmdDiscoCC51)
			_, _ = cam.WriteToUDP(res, addr)
		}
	}()

	port := cam.LocalAddr().(*net.UDPAddr).Port
	hits, err := SweepCC51("127.0.0.1", "UID", "key", []int{port}, 1000, 200*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, []SweepHit{{Port: port, Proto: "cc51"}}, hits)
}

func TestSweepCC51NeedsIP(t *testing.T) {
	_, err := SweepCC51("camera.example", "UID", "key", nil, 0, 0)
	require.Error(t, err)
}
