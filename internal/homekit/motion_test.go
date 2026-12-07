package homekit

import (
	"bufio"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/stretchr/testify/require"
)

// testSource builds a HomeKit source with made-up keys and the given device_id.
func testSource(deviceID string) string {
	return "homekit://192.0.2.10:51826?client_id=00000000-0000-0000-0000-000000000001&client_private=00&device_id=" + deviceID + "&device_public=00"
}

func TestMotionDeviceIDNeedsTheMotionOption(t *testing.T) {
	const id = "02:00:00:00:00:01"
	require.Equal(t, id, motionDeviceID([]string{"ffmpeg:other", testSource(id) + "#motion=1"}))
	require.Equal(t, id, motionDeviceID([]string{testSource(id) + "#bitrate=1920K#motion=1"}))
	require.Empty(t, motionDeviceID([]string{testSource(id)}), "without #motion=1")
	require.Empty(t, motionDeviceID([]string{testSource(id) + "#motion=0"}))
	require.Empty(t, motionDeviceID([]string{"rtsp://192.0.2.10/x#motion=1"}), "not a HomeKit source")
	require.Empty(t, motionDeviceID([]string{"homekit://192.0.2.10:51826?client_id=x#motion=1"}), "no device_id")
	require.Empty(t, motionDeviceID(nil))
}

func TestMotionHubKeepsTheLatestStateForSlowReaders(t *testing.T) {
	h := newMotionHub()
	ch, current, cancel := h.subscribe("a")
	defer cancel()
	require.Equal(t, homekit.MotionUnknown, current)

	h.set("a", homekit.MotionDetected)
	require.Equal(t, homekit.MotionDetected, <-ch)

	h.set("a", homekit.MotionClear)
	h.set("a", homekit.MotionDetected) // the reader was busy: only the latest is kept
	require.Equal(t, homekit.MotionDetected, <-ch)
	select {
	case s := <-ch:
		t.Fatalf("stale state delivered: %v", s)
	default:
	}

	h.set("b", homekit.MotionClear) // another camera
	select {
	case s := <-ch:
		t.Fatalf("state of another camera delivered: %v", s)
	default:
	}

	_, current, cancel2 := h.subscribe("a")
	defer cancel2()
	require.Equal(t, homekit.MotionDetected, current, "a new subscriber gets the current state")
}

func TestMotionHubCancelStopsDelivery(t *testing.T) {
	h := newMotionHub()
	ch, _, cancel := h.subscribe("a")
	cancel()
	h.set("a", homekit.MotionDetected)
	select {
	case <-ch:
		t.Fatal("state delivered after cancel")
	default:
	}
}

// The motion option wires the producer to the hub, under the device_id of
// its URL; without it, the producer does not subscribe.
func TestStreamOptionsWireMotion(t *testing.T) {
	const id = "02:00:00:00:00:05"
	client := &homekit.Client{}
	setOptions(client, testSource(id), "bitrate=1920K#motion=1")
	require.True(t, client.Motion)
	require.NotNil(t, client.OnMotion)
	require.True(t, client.Backchannel, "default kept")
	require.NotZero(t, client.Bitrate, "other options still read")

	ch, _, cancel := motions.subscribe(id)
	defer cancel()
	client.OnMotion(homekit.MotionDetected, nil)
	select {
	case s := <-ch:
		require.Equal(t, homekit.MotionDetected, s)
	case <-time.After(time.Second):
		t.Fatal("the motion state did not reach the hub")
	}

	plain := &homekit.Client{}
	setOptions(plain, testSource(id), "bitrate=1920K")
	require.False(t, plain.Motion)
	require.Nil(t, plain.OnMotion)

	bare := &homekit.Client{}
	setOptions(bare, testSource(id), "")
	require.True(t, bare.Backchannel)
	require.False(t, bare.Motion)
}

// newMotionStream registers a stream for the API tests.
func newMotionStream(t *testing.T, name, source string) {
	t.Helper()
	streams.HandleFunc("homekit", streamHandler)
	_, err := streams.New(name, source)
	require.NoError(t, err)
	t.Cleanup(func() { streams.Delete(name) })
}

// readLine returns the next line of an event stream, without its newline.
func readLine(t *testing.T, br *bufio.Reader) string {
	t.Helper()
	line, err := br.ReadString('\n')
	require.NoError(t, err)
	return strings.TrimSuffix(line, "\n")
}

// readEvent returns the data of the next motion event, skipping other lines.
func readEvent(t *testing.T, br *bufio.Reader) string {
	t.Helper()
	for {
		if data, ok := strings.CutPrefix(readLine(t, br), "data: "); ok {
			return data
		}
	}
}

func openMotionAPI(t *testing.T, query string) *http.Response {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(apiHomekitMotion))
	t.Cleanup(srv.Close)
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Get(srv.URL + query)
	require.NoError(t, err)
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func TestMotionAPIStreamsStateChanges(t *testing.T) {
	const id = "02:00:00:00:00:02"
	newMotionStream(t, "motion_api_changes", testSource(id)+"#motion=1")

	res := openMotionAPI(t, "?src=motion_api_changes")
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "text/event-stream", res.Header.Get("Content-Type"))

	br := bufio.NewReader(res.Body)
	require.Equal(t, "event: motion", readLine(t, br))
	require.Equal(t, `data: {"motion":null}`, readLine(t, br), "current state first")

	motions.set(id, homekit.MotionDetected)
	require.Equal(t, `{"motion":true}`, readEvent(t, br))
	motions.set(id, homekit.MotionClear)
	require.Equal(t, `{"motion":false}`, readEvent(t, br))
	motions.set(id, homekit.MotionUnknown)
	require.Equal(t, `{"motion":null}`, readEvent(t, br))
}

func TestMotionAPISendsPings(t *testing.T) {
	saved := motionPing
	motionPing = 20 * time.Millisecond
	t.Cleanup(func() { motionPing = saved })

	newMotionStream(t, "motion_api_pings", testSource("02:00:00:00:00:03")+"#motion=1")
	br := bufio.NewReader(openMotionAPI(t, "?src=motion_api_pings").Body)
	readEvent(t, br)

	for {
		if line := readLine(t, br); strings.HasPrefix(line, ":") {
			return
		}
	}
}

func TestMotionAPIRefusesStreamsWithoutMotion(t *testing.T) {
	newMotionStream(t, "motion_api_plain", testSource("02:00:00:00:00:04"))

	for _, query := range []string{"?src=motion_api_plain", "?src=motion_api_missing", ""} {
		res := openMotionAPI(t, query)
		require.Equal(t, http.StatusNotFound, res.StatusCode, query)
	}
}

func TestStreamOptionsWireKeepAlive(t *testing.T) {
	const id = "02:00:00:00:00:06"
	client := &homekit.Client{}
	setOptions(client, testSource(id), "bitrate=1920K#keepalive=600")
	require.Equal(t, 600*time.Second, client.KeepAlive)
	require.NotNil(t, client.OnKeepAlive)
	require.False(t, client.Motion, "keep-alive without motion")
	require.NotZero(t, client.Bitrate, "other options still read")
	client.OnKeepAlive(errors.New("closed")) // logs, does not panic
	client.OnKeepAlive(nil)

	both := &homekit.Client{}
	setOptions(both, testSource(id), "motion=1#keepalive=600")
	require.True(t, both.Motion)
	require.Equal(t, 600*time.Second, both.KeepAlive)

	for _, q := range []string{"", "bitrate=1920K", "keepalive=0", "keepalive=9", "keepalive=-600", "keepalive=abc", "keepalive=3601", "keepalive=9999999999"} {
		off := &homekit.Client{}
		setOptions(off, testSource(id), q)
		require.Zero(t, off.KeepAlive, q)
		require.Nil(t, off.OnKeepAlive, q)
	}

	min := &homekit.Client{}
	setOptions(min, testSource(id), "keepalive=10")
	require.Equal(t, homekit.KeepAliveMin, min.KeepAlive)

	max := &homekit.Client{}
	setOptions(max, testSource(id), "keepalive=3600")
	require.Equal(t, homekit.KeepAliveMax, max.KeepAlive)
}
