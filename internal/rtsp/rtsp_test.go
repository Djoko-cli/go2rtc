package rtsp

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

func TestBackchannelConsumerMedia(t *testing.T) {
	cons := backchannelConsumerMedia()
	require.Equal(t, core.KindAudio, cons.Kind)
	require.Equal(t, core.DirectionRecvonly, cons.Direction)
	require.Equal(t, &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}, cons.Codecs[0], "Opus first, as before")

	// Opus two-way audio (Logitech Circle View): unchanged
	opus := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}}}
	_, consCodec := opus.MatchMedia(backchannelConsumerMedia())
	require.NotNil(t, consCodec)
	require.Equal(t, core.CodecOpus, consCodec.Name)

	// AAC-ELD two-way audio of a HomeKit camera without Opus (Aqara G4)
	eld := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecELD, ClockRate: 16000, Channels: 1}}}
	prodCodec, consCodec := eld.MatchMedia(backchannelConsumerMedia())
	require.NotNil(t, prodCodec)
	require.Equal(t, core.CodecELD, consCodec.Name)
	require.Equal(t, uint32(16000), consCodec.ClockRate)

	// the DESCRIBE answer for this track, built as pkg/rtsp/server.go builds it for c.Receivers:
	// the consumer codec, sendonly; what the go2rtc Intercom extension reads
	sdp, err := core.MarshalSDP("go2rtc", []*core.Media{{
		Kind: core.GetKind(consCodec.Name), Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{consCodec}, ID: "trackID=2",
	}})
	require.NoError(t, err)
	require.Contains(t, string(sdp), "a=rtpmap:0 MPEG4-GENERIC/16000/1")
	require.Contains(t, string(sdp), "a=sendonly")

	// a new media each call: the server keeps the matched codec in the consumer track
	require.NotSame(t, backchannelConsumerMedia().Codecs[0], backchannelConsumerMedia().Codecs[0])
}
