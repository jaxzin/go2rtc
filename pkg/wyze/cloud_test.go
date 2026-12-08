package wyze

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSetAuthIsUsedByGetCameraList(t *testing.T) {
	var sent map[string]any
	c := NewCloud("", "")
	c.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&sent))
		body := `{"code":"1","data":{"device_list":[
			{"nickname":"Garden Cam","product_model":"HL_CAM4","product_type":"Camera","device_params":{"ip":"192.0.2.10","dtls":1}},
			{"nickname":"Roof Duo","product_model":"GW_DUO","product_type":"Camera","device_params":{}}
		]}}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
	})}

	c.SetAuth("token-1", "phone-1")
	cams, err := c.GetCameraList()
	require.NoError(t, err)

	require.Equal(t, "token-1", sent["access_token"])
	require.Equal(t, "phone-1", sent["phone_id"])
	require.Len(t, cams, 1)
	require.Equal(t, "Garden Cam", cams[0].Nickname)
}
