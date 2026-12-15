package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/stretchr/testify/require"
)

func TestStreamOptionsWireTimeout(t *testing.T) {
	const id = "02:00:00:00:00:21"
	client := &homekit.Client{}
	setOptions(client, testSource(id), "bitrate=2048K#doorbell=1#timeout=30")
	require.Equal(t, 30*time.Second, client.Timeout)
	require.True(t, client.Doorbell, "other options still read")

	for _, q := range []string{"", "bitrate=2048K", "timeout=0", "timeout=1", "timeout=121", "timeout=-5", "timeout=abc", "timeout=10s", "timeout=99999999999999999999"} {
		off := &homekit.Client{}
		setOptions(off, testSource(id), q)
		require.Zero(t, off.Timeout, q)
		require.NotNil(t, off.OnEnd, "the end of a stream is always logged: %q", q)
	}

	min := &homekit.Client{}
	setOptions(min, testSource(id), "timeout=2")
	require.Equal(t, homekit.TimeoutMin, min.Timeout)
	max := &homekit.Client{}
	setOptions(max, testSource(id), "timeout=120")
	require.Equal(t, homekit.TimeoutMax, max.Timeout)

	client.OnEnd(homekit.StreamEnd{Timeout: 5 * time.Second}) // logs, does not panic
	client.OnEnd(homekit.StreamEnd{Stopped: true})
}

func TestStreamEndLine(t *testing.T) {
	line := streamEndLine("02:00:00:00:00:22", homekit.StreamEnd{
		Timeout: 5 * time.Second, Length: 12345 * time.Millisecond,
		Video: 300, Audio: 120, FirstVideo: 1200 * time.Millisecond, LastVideo: 5001 * time.Millisecond,
		RTCP: 7, Rejected: 2, Service: 26, Statuses: "26:in-use 27:available",
		VideoReports: 3, VideoSent: 4321, AudioReports: 2, AudioSent: 99,
		Drops: srtp.Drops{UnknownSSRC: 3, LastUnknownSSRC: 0xabcd, OtherType: 0, LastOtherType: 0},
	})
	require.Equal(t, "[homekit] stream 02:00:00:00:00:22 ended: no packet for 5s, after 12.345s, service 26 (26:in-use 27:available), video=300 audio=120, "+
		"first video after 1.2s, last video 5.001s before the end, rtcp=7, rejected rtp=2, "+
		"camera sender reports: video 3 (sent 4321), audio 2 (sent 99), "+
		"srtp server drops: unknown ssrc=3 (last 0000abcd), other type=0", line)

	line = streamEndLine("x", homekit.StreamEnd{Stopped: true, FirstVideo: -1, LastVideo: -1, Drops: srtp.Drops{OtherType: 1, LastOtherType: 96}})
	require.Contains(t, line, "ended: stopped")
	require.Contains(t, line, "no video packet")
	require.Contains(t, line, "other type=1 (last 96)")
}

func TestStreamOptionsWireEndSession(t *testing.T) {
	const id = "02:00:00:00:00:23"
	on := &homekit.Client{}
	setOptions(on, testSource(id), "bitrate=2048K#doorbell=1#endsession=1")
	require.True(t, on.EndSession)
	require.True(t, on.Doorbell, "other options still read")

	for _, q := range []string{"", "bitrate=2048K", "endsession=0", "endsession=yes"} {
		off := &homekit.Client{}
		setOptions(off, testSource(id), q)
		require.False(t, off.EndSession, "without the option, the stop is unchanged: %q", q)
	}
}
