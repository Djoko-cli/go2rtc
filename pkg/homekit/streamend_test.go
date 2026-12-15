package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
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
