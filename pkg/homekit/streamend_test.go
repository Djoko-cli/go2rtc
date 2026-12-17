package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/stretchr/testify/require"
)

func TestClientTimeoutDefaultsToConnDeadline(t *testing.T) {
	require.Equal(t, core.ConnDeadline, (&Client{}).timeout(), "without the option, the wait is unchanged")
	require.Equal(t, 30*time.Second, (&Client{Timeout: 30 * time.Second}).timeout())
}

func TestStreamStatsEndWithVideo(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := newStreamStats(t0)
	s.onVideo(t0) // a packet at the very start still counts as the first
	s.onVideo(t0.Add(2 * time.Second))
	s.onVideo(t0.Add(3 * time.Second))
	s.onAudio()

	before := srtp.Drops{UnknownSSRC: 5, LastUnknownSSRC: 0x1, OtherType: 2, LastOtherType: 96}
	after := srtp.Drops{UnknownSSRC: 8, LastUnknownSSRC: 0xabcd, OtherType: 2, LastOtherType: 96}
	end := s.end(t0.Add(8*time.Second), false, 5*time.Second, before, after, 4, 1)

	require.Equal(t, StreamEnd{
		Stopped:    false,
		Timeout:    5 * time.Second,
		Length:     8 * time.Second,
		Video:      3,
		Audio:      1,
		FirstVideo: time.Nanosecond,
		LastVideo:  5 * time.Second,
		RTCP:       4,
		Rejected:   1,
		Drops:      srtp.Drops{UnknownSSRC: 3, LastUnknownSSRC: 0xabcd},
	}, end, "drops are the difference; no other type during the stream, so no last one")
}

func TestStreamStatsEndWithoutVideo(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := newStreamStats(t0)
	end := s.end(t0.Add(5*time.Second), true, 5*time.Second, srtp.Drops{}, srtp.Drops{}, 0, 0)
	require.True(t, end.Stopped)
	require.Equal(t, time.Duration(-1), end.FirstVideo, "no video: -1, never 0")
	require.Equal(t, time.Duration(-1), end.LastVideo)
	require.Zero(t, end.Video)
}

func streamingService(iid uint64, status string) *hap.Service {
	return &hap.Service{Type: "110", IID: iid, Characters: []*hap.Character{
		{Type: "120", IID: iid + 1, Format: "tlv8", Value: status},
	}}
}

// StreamingStatus TLV8 values: AQEA available, AQEB in use, AQEC unavailable.
func TestFreeStreamTakesTheFirstAvailableAndReportsAll(t *testing.T) {
	acc := &hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "3E", IID: 1},
		streamingService(26, "AQEB"),
		streamingService(27, "AQEA"),
		streamingService(28, "AQEA"),
	}}
	srv, statuses, err := camera.FreeStream(acc)
	require.NoError(t, err)
	require.Equal(t, uint64(27), srv.IID, "the first available, not the first service")
	require.Equal(t, "26:in-use 27:available 28:available", statuses, "every status, also after the choice")

	_, statuses, err = camera.FreeStream(&hap.Accessory{AID: 1, Services: []*hap.Service{
		streamingService(26, "AQEB"), streamingService(27, "AQEC"),
	}})
	require.Error(t, err)
	require.Equal(t, "26:in-use 27:unavailable", statuses, "the statuses explain the refusal")
}

func TestStopEndsTheStreamSessionOnlyWithTheOption(t *testing.T) {
	for _, on := range []bool{false, true} {
		ended := 0
		c := &Client{EndSession: on, Connection: core.Connection{}}
		c.closeStream = func() error { ended++; return nil }
		require.NoError(t, c.Stop())
		require.NoError(t, c.Stop(), "a second stop")
		if on {
			require.Equal(t, 1, ended, "the end command is sent once")
		} else {
			require.Zero(t, ended, "without the option, no end command")
		}
	}
}

func TestStopDoesNotWaitForASilentCamera(t *testing.T) {
	saved := endStreamWait
	endStreamWait = 50 * time.Millisecond
	t.Cleanup(func() { endStreamWait = saved })

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	c := &Client{EndSession: true}
	c.closeStream = func() error { <-release; return nil } // the camera never answers

	start := time.Now()
	require.NoError(t, c.Stop())
	require.Less(t, time.Since(start), time.Second, "the stop waited for the camera")
}

func TestEndStreamWaitsForABackgroundRequest(t *testing.T) {
	c := &Client{EndSession: true}
	order := make(chan string, 2)
	c.closeStream = func() error { order <- "end"; return nil }

	c.hapMu.Lock() // a background request in progress
	go func() {
		time.Sleep(20 * time.Millisecond)
		order <- "request done"
		c.hapMu.Unlock()
	}()
	c.endStream()
	require.Equal(t, "request done", <-order)
	require.Equal(t, "end", <-order, "the end command waits for the request in progress")
}

func TestEndStreamWithoutTheOptionAndOnStop(t *testing.T) {
	ended, stops := 0, 0
	c := &Client{Connection: core.Connection{}}
	c.closeStream = func() error { ended++; return nil }
	c.OnStop = func() { stops++ }

	c.EndStream() // the exit of go2rtc: the camera frees the session, without #endsession
	require.Equal(t, 1, ended)
	c.EndStream()
	require.Equal(t, 1, ended, "the end command is sent once")

	require.NoError(t, c.Stop())
	require.Equal(t, 1, stops)
}
