package homekit

import (
	"bufio"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/stretchr/testify/require"
)

func TestDoorbellDeviceIDNeedsTheDoorbellOption(t *testing.T) {
	const id = "02:00:00:00:00:11"
	require.Equal(t, id, optionDeviceID([]string{"ffmpeg:other", testSource(id) + "#doorbell=1"}, "doorbell"))
	require.Equal(t, id, optionDeviceID([]string{testSource(id) + "#motion=1#doorbell=1#keepalive=600"}, "doorbell"))
	require.Empty(t, optionDeviceID([]string{testSource(id) + "#motion=1"}, "doorbell"), "motion only")
	require.Empty(t, optionDeviceID([]string{testSource(id) + "#doorbell=0"}, "doorbell"))
	require.Empty(t, optionDeviceID([]string{testSource(id) + "#doorbell=1"}, "motion"), "doorbell only")
}

func TestDoorbellHubDeliversEveryPressInOrder(t *testing.T) {
	h := newDoorbellHub()
	ch, current, cancel := h.subscribe("a")
	defer cancel()
	require.Equal(t, homekit.DoorbellUnknown, current)

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	h.setState("a", homekit.DoorbellSubscribed)
	h.press("a", homekit.DoorbellSinglePress, t0)
	h.press("a", homekit.DoorbellSinglePress, t0.Add(time.Second)) // the reader was busy: both are kept
	h.press("a", homekit.DoorbellLongPress, t0.Add(2*time.Second))
	h.press("b", homekit.DoorbellSinglePress, t0) // another camera

	require.Equal(t, doorbellMsg{state: homekit.DoorbellSubscribed}, <-ch)
	require.Equal(t, doorbellMsg{homekit.DoorbellSubscribed, true, homekit.DoorbellSinglePress, t0}, <-ch)
	require.Equal(t, doorbellMsg{homekit.DoorbellSubscribed, true, homekit.DoorbellSinglePress, t0.Add(time.Second)}, <-ch)
	require.Equal(t, doorbellMsg{homekit.DoorbellSubscribed, true, homekit.DoorbellLongPress, t0.Add(2 * time.Second)}, <-ch)
	select {
	case m := <-ch:
		t.Fatalf("message of another camera delivered: %+v", m)
	default:
	}

	_, current, cancel2 := h.subscribe("a")
	defer cancel2()
	require.Equal(t, homekit.DoorbellSubscribed, current, "a new subscriber gets the current state")
}

// A subscriber too slow to take every message is cut off, never left with a
// press silently missing.
func TestDoorbellHubCutsOffASlowSubscriber(t *testing.T) {
	h := newDoorbellHub()
	slow, _, cancelSlow := h.subscribe("a")
	fast, _, cancelFast := h.subscribe("a")
	defer cancelFast()

	for i := 0; i < doorbellQueue+1; i++ {
		h.press("a", homekit.DoorbellSinglePress, time.Time{})
		<-fast
	}
	for i := 0; i < doorbellQueue; i++ {
		_, ok := <-slow
		require.True(t, ok, "message %d", i)
	}
	_, ok := <-slow
	require.False(t, ok, "the slow subscriber is closed instead of losing a press")
	cancelSlow() // no second close

	h.press("a", homekit.DoorbellSinglePress, time.Time{})
	_, ok = <-fast
	require.True(t, ok, "the other subscriber keeps going")
}

func TestStreamOptionsWireDoorbell(t *testing.T) {
	const id = "02:00:00:00:00:12"
	client := &homekit.Client{}
	setOptions(client, testSource(id), "motion=1#doorbell=1#keepalive=600")
	require.True(t, client.Doorbell)
	require.True(t, client.Motion)
	require.Equal(t, 600*time.Second, client.KeepAlive)
	require.NotNil(t, client.OnDoorbell)
	require.NotNil(t, client.OnPress)

	ch, _, cancel := doorbells.subscribe(id)
	defer cancel()
	client.OnDoorbell(homekit.DoorbellSubscribed, nil)
	client.OnPress(homekit.DoorbellDoublePress)
	client.OnDoorbell(homekit.DoorbellUnknown, errors.New("refused")) // logs, does not panic
	require.Equal(t, homekit.DoorbellSubscribed, (<-ch).state)
	m := <-ch
	require.True(t, m.pressed)
	require.Equal(t, homekit.DoorbellDoublePress, m.press)
	require.WithinDuration(t, time.Now(), m.time, time.Second)
	require.Equal(t, homekit.DoorbellUnknown, (<-ch).state)

	for _, q := range []string{"", "motion=1", "doorbell=0", "doorbell=yes"} {
		off := &homekit.Client{}
		setOptions(off, testSource(id), q)
		require.False(t, off.Doorbell, q)
		require.Nil(t, off.OnDoorbell, q)
		require.Nil(t, off.OnPress, q)
	}
}

func openDoorbellAPI(t *testing.T, query string) *http.Response {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(apiHomekitDoorbell))
	t.Cleanup(srv.Close)
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Get(srv.URL + query)
	require.NoError(t, err)
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func TestDoorbellAPIStreamsStateAndPresses(t *testing.T) {
	const id = "02:00:00:00:00:13"
	newMotionStream(t, "doorbell_api_events", testSource(id)+"#motion=1#doorbell=1")

	res := openDoorbellAPI(t, "?src=doorbell_api_events")
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "text/event-stream", res.Header.Get("Content-Type"))

	br := bufio.NewReader(res.Body)
	require.Equal(t, "event: state", readLine(t, br))
	require.Equal(t, `data: {"state":"unknown"}`, readLine(t, br), "current state first")

	doorbells.setState(id, homekit.DoorbellSubscribed)
	require.Equal(t, `{"state":"subscribed"}`, readEvent(t, br))

	t0 := time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.FixedZone("UTC+4", 4*3600))
	doorbells.press(id, homekit.DoorbellSinglePress, t0)
	doorbells.press(id, homekit.DoorbellSinglePress, t0)
	readLine(t, br) // blank line ending the previous event
	require.Equal(t, "event: press", readLine(t, br))
	require.Equal(t, `data: {"press":"single","value":0,"time":"2026-01-01T23:04:05.006Z"}`, readLine(t, br))
	require.Equal(t, `{"press":"single","value":0,"time":"2026-01-01T23:04:05.006Z"}`, readEvent(t, br), "two presses, two events")

	doorbells.press(id, homekit.DoorbellDoublePress, t0)
	require.Contains(t, readEvent(t, br), `"press":"double","value":1`)
	doorbells.press(id, homekit.DoorbellLongPress, t0)
	require.Contains(t, readEvent(t, br), `"press":"long","value":2`)

	doorbells.setState(id, homekit.DoorbellUnknown)
	require.Equal(t, `{"state":"unknown"}`, readEvent(t, br))
}

func TestDoorbellAPISendsPings(t *testing.T) {
	saved := doorbellPing
	doorbellPing = 20 * time.Millisecond
	t.Cleanup(func() { doorbellPing = saved })

	newMotionStream(t, "doorbell_api_pings", testSource("02:00:00:00:00:14")+"#doorbell=1")
	br := bufio.NewReader(openDoorbellAPI(t, "?src=doorbell_api_pings").Body)
	readEvent(t, br)

	for {
		if line := readLine(t, br); strings.HasPrefix(line, ":") {
			return
		}
	}
}

func TestDoorbellAPIRefusesStreamsWithoutDoorbell(t *testing.T) {
	newMotionStream(t, "doorbell_api_motion", testSource("02:00:00:00:00:15")+"#motion=1")

	for _, query := range []string{"?src=doorbell_api_motion", "?src=doorbell_api_missing", ""} {
		res := openDoorbellAPI(t, query)
		require.Equal(t, http.StatusNotFound, res.StatusCode, query)
	}
}

// The motion API is unchanged by the doorbell: a stream with the doorbell
// option only has no motion.
func TestMotionAPIIgnoresTheDoorbellOption(t *testing.T) {
	newMotionStream(t, "doorbell_api_only", testSource("02:00:00:00:00:16")+"#doorbell=1")
	require.Equal(t, http.StatusNotFound, openMotionAPI(t, "?src=doorbell_api_only").StatusCode)
}
