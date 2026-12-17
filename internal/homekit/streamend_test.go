package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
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

func TestStreamOptionsWireStats(t *testing.T) {
	const id = "02:00:00:00:00:24"
	on := &homekit.Client{}
	setOptions(on, testSource(id), "doorbell=1#timeout=30#stats=600")
	require.Equal(t, 10*time.Minute, on.StatsEvery)
	require.NotNil(t, on.OnStats)
	require.Equal(t, 30*time.Second, on.Timeout, "other options still read")
	on.OnStats(homekit.StreamEnd{Running: true}) // logs, does not panic

	for _, q := range []string{"", "stats=0", "stats=59", "stats=3601", "stats=abc"} {
		off := &homekit.Client{}
		setOptions(off, testSource(id), q)
		require.Zero(t, off.StatsEvery, q)
		require.Nil(t, off.OnStats, q)
	}
}

func TestStreamRunningLineWithUnknownSSRCs(t *testing.T) {
	first := time.Date(2026, 1, 1, 18, 20, 1, 0, time.UTC)
	line := streamEndLine("x", homekit.StreamEnd{
		Running: true, Length: 10 * time.Minute, FirstVideo: time.Second,
		Unknown: []srtp.UnknownSSRC{
			{SSRC: 0xaa6ca055, RTP: 13000, RTCP: 12, PayloadType: 0x80 | 110, From: "192.0.2.20:51000", First: first, Last: first.Add(time.Hour)},
			{SSRC: 2, RTCP: 4, PayloadType: 200, From: "192.0.2.21:52000", First: first, Last: first},
		},
	})
	require.Contains(t, line, "stream x running, after 10m0s")
	require.NotContains(t, line, "ended")
	require.Contains(t, line, ", unknown ssrc seen: aa6ca055 rtp pt 110 x13000 rtcp x12 from 192.0.2.20:51000 (first 18:20:01Z, last 19:20:01Z); "+
		"00000002 rtcp type 200 x4 from 192.0.2.21:52000 (first 18:20:01Z, last 18:20:01Z)")
}

func TestStreamOptionsWireAudioWatch(t *testing.T) {
	const id = "02:00:00:00:00:25"
	on := &homekit.Client{}
	setOptions(on, testSource(id), "doorbell=1#timeout=30#audiowatch=300")
	require.Equal(t, 5*time.Minute, on.AudioWatch)
	require.Equal(t, 30*time.Second, on.Timeout, "other options still read")

	for _, q := range []string{"", "audiowatch=0", "audiowatch=59", "audiowatch=3601", "audiowatch=abc", "audiowatch=5m"} {
		off := &homekit.Client{}
		setOptions(off, testSource(id), q)
		require.Zero(t, off.AudioWatch, q)
	}
}

func TestStreamEndLineAudioSilent(t *testing.T) {
	line := streamEndLine("x", homekit.StreamEnd{AudioSilent: 5 * time.Minute, Timeout: 30 * time.Second, FirstVideo: time.Second})
	require.Contains(t, line, "ended: no camera audio for 5m0s, restarting")
	require.NotContains(t, line, "no packet for")
}

func TestStreamStartLine(t *testing.T) {
	line := streamStartLine("02:00:00:00:00:27", homekit.StreamStart{
		Service: 26, Statuses: "26:available 27:available", Width: 1280, Height: 720,
		Audio: &core.Codec{Name: core.CodecELD, ClockRate: 16000}, AudioReader: false,
	})
	require.Equal(t, "[homekit] stream 02:00:00:00:00:27 started: service 26 (26:available 27:available), video 1280x720, audio ELD/16000, audio reader: no", line)

	line = streamStartLine("x", homekit.StreamStart{Service: 9, AudioReader: true, Audio: &core.Codec{Name: core.CodecOpus, ClockRate: 24000}})
	require.Contains(t, line, "audio OPUS/24000, audio reader: yes")
	require.Contains(t, streamStartLine("x", homekit.StreamStart{}), "audio none")

	require.Equal(t, "[homekit] stream x: audio reader joined, ELD/16000", audioReaderLine("x", &core.Codec{Name: core.CodecELD, ClockRate: 16000}))
}

func TestStreamOptionsWireStart(t *testing.T) {
	client := &homekit.Client{}
	setOptions(client, testSource("02:00:00:00:00:28"), "")
	require.NotNil(t, client.OnStart, "the start of a stream is always logged")
	require.NotNil(t, client.OnAudioReader)
	client.OnStart(homekit.StreamStart{})
	client.OnAudioReader(&core.Codec{Name: core.CodecELD})
}
