package homekit

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
	pionsrtp "github.com/pion/srtp/v3"
	"github.com/stretchr/testify/require"
)

// a camera entry of the Supported Audio Stream Configuration, mono, with these sample rates
func audioEntry(codecType byte, rates ...byte) camera.AudioCodecConfiguration {
	return camera.AudioCodecConfiguration{
		CodecType:   codecType,
		CodecParams: []camera.AudioCodecParameters{{Channels: 1, SampleRate: rates}},
	}
}

var (
	accWithSpeaker    = &hap.Accessory{Services: []*hap.Service{{Type: "110"}, {Type: serviceSpeaker}}}
	accWithoutSpeaker = &hap.Accessory{Services: []*hap.Service{{Type: "110"}}}
)

// eldPayload is a consumer RTP payload (MPEG4-GENERIC, AAC-hbr): the AU headers length in bits,
// one 16-bit AU header per frame (size << 3, index 0), then the frames
func eldPayload(frames ...[]byte) []byte {
	b := binary.BigEndian.AppendUint16(nil, uint16(16*len(frames)))
	for _, f := range frames {
		b = binary.BigEndian.AppendUint16(b, uint16(len(f))<<3)
	}
	for _, f := range frames {
		b = append(b, f...)
	}
	return b
}

// cameraPayload is what the camera gets for one frame: one AU header, then the frame
func cameraPayload(frame []byte) []byte {
	return append([]byte{0x00, 0x10, byte(len(frame) >> 5), byte(len(frame) << 3)}, frame...)
}

// newTestELDClient: a client that offers the AAC-ELD backchannel, with an audio session added to
// the SRTP server whose remote side is a fake camera, before Start
func newTestELDClient(t *testing.T) (*Client, *testCamera) {
	cam := newTestCamera(t)

	server := srtp.NewServer("127.0.0.1:0")
	session := &srtp.Session{
		Local:        newBackchannelEndpoint(0, 1234),
		Remote:       newBackchannelEndpoint(cam.port(), 5678),
		PayloadType:  110,
		RTCPInterval: time.Hour,
	}
	server.AddSession(session)

	var err error
	cam.ctx, err = pionsrtp.CreateContext(session.Local.MasterKey, session.Local.MasterSalt, pionsrtp.ProtectionProfileAes128CmHmacSha1_80)
	require.NoError(t, err)

	return &Client{srtp: server, audioSession: session, backchannelCodec: core.CodecELD}, cam
}

// newTestELDBackchannel: the same client once Start chose AAC-ELD at this sample rate
func newTestELDBackchannel(t *testing.T, rate byte) (*Client, *testCamera) {
	client, cam := newTestELDClient(t)
	entry := audioEntry(camera.AudioCodecTypeAACELD, rate)
	client.startBackchannel(trackToAudio(nil, &entry))
	return client, cam
}

func newELDTrack() (*core.Media, *core.Receiver) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly}
	// as the RTSP server gives it: RTP, payload type of its SDP
	return media, core.NewReceiver(media, &core.Codec{Name: core.CodecELD, ClockRate: 16000, Channels: 1})
}

func timestamps(packets []*rtp.Packet) []uint32 {
	var ts []uint32
	for _, p := range packets {
		ts = append(ts, p.Timestamp)
	}
	return ts
}

func TestOfferBackchannel(t *testing.T) {
	eld16 := audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz)
	opus := audioEntry(camera.AudioCodecTypeOpus, camera.AudioCodecSampleRate16Khz, camera.AudioCodecSampleRate24Khz)

	// Aqara G4: AAC-ELD 16 kHz mono only, with a speaker
	media, codec := offerBackchannel(accWithSpeaker, []camera.AudioCodecConfiguration{eld16})
	require.Equal(t, core.CodecELD, codec)
	require.NotNil(t, media)
	require.Equal(t, core.KindAudio, media.Kind)
	require.Equal(t, core.DirectionSendonly, media.Direction)
	require.Equal(t, []*core.Codec{{Name: core.CodecELD, ClockRate: 16000, Channels: 1}}, media.Codecs)

	// no speaker: nothing can play two-way audio
	media, codec = offerBackchannel(accWithoutSpeaker, []camera.AudioCodecConfiguration{eld16})
	require.Nil(t, media)
	require.Equal(t, "", codec)

	// Opus and AAC-ELD (Logitech Circle View): Opus, as before, with or without a speaker
	for _, acc := range []*hap.Accessory{accWithSpeaker, accWithoutSpeaker} {
		media, codec = offerBackchannel(acc, []camera.AudioCodecConfiguration{eld16, opus})
		require.Equal(t, core.CodecOpus, codec)
		require.Equal(t, []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}}, media.Codecs)
	}

	// AAC-ELD at 8 and 16 kHz: one codec per sample rate, in the camera order; unknown rates skipped
	media, _ = offerBackchannel(accWithSpeaker, []camera.AudioCodecConfiguration{
		audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate8Khz, camera.AudioCodecSampleRate16Khz, 7),
	})
	require.Equal(t, []*core.Codec{
		{Name: core.CodecELD, ClockRate: 8000, Channels: 1},
		{Name: core.CodecELD, ClockRate: 16000, Channels: 1},
	}, media.Codecs)

	// neither Opus nor AAC-ELD, or an AAC-ELD entry without any known rate
	for _, codecs := range [][]camera.AudioCodecConfiguration{
		{audioEntry(camera.AudioCodecTypePCMU, camera.AudioCodecSampleRate8Khz)},
		{audioEntry(camera.AudioCodecTypeAACELD, 7)},
		{{CodecType: camera.AudioCodecTypeAACELD}},
	} {
		media, codec = offerBackchannel(accWithSpeaker, codecs)
		require.Nil(t, media)
		require.Equal(t, "", codec)
	}
}

func TestRTPTime(t *testing.T) {
	// HAP mandatory RTP times: AAC-ELD frames are 480 samples
	require.Equal(t, uint8(60), rtpTime(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate8Khz))
	require.Equal(t, uint8(30), rtpTime(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz))
	require.Equal(t, uint8(20), rtpTime(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate24Khz))
	// Opus and the others keep 20 ms
	require.Equal(t, uint8(20), rtpTime(camera.AudioCodecTypeOpus, camera.AudioCodecSampleRate16Khz))
	require.Equal(t, uint8(20), rtpTime(camera.AudioCodecTypeOpus, camera.AudioCodecSampleRate24Khz))
	require.Equal(t, uint8(20), rtpTime(camera.AudioCodecTypePCMU, camera.AudioCodecSampleRate8Khz))
}

func TestTrackToAudioRTPTime(t *testing.T) {
	eld16 := audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz)

	// AAC-ELD at 16 kHz: 30 ms
	require.Equal(t, []uint8{30}, trackToAudio(nil, &eld16).CodecParams[0].RTPTime)
	require.Equal(t, []uint8{30}, trackToAudio(core.NewReceiver(nil, eld16k), &eld16).CodecParams[0].RTPTime)

	// an Opus reader keeps 20 ms
	audio := trackToAudio(core.NewReceiver(nil, &core.Codec{Name: core.CodecOpus, ClockRate: 16000, Channels: 1}), &eld16)
	require.Equal(t, byte(camera.AudioCodecTypeOpus), audio.CodecType)
	require.Equal(t, []uint8{20}, audio.CodecParams[0].RTPTime)
}

func TestEldConfig(t *testing.T) {
	codecs := []camera.AudioCodecConfiguration{
		audioEntry(camera.AudioCodecTypeOpus, camera.AudioCodecSampleRate24Khz),
		audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate8Khz, camera.AudioCodecSampleRate16Khz),
	}

	conf := eldConfig(codecs)
	require.NotNil(t, conf)
	require.Equal(t, byte(camera.AudioCodecTypeAACELD), conf.CodecType)
	require.Equal(t, []byte{camera.AudioCodecSampleRate16Khz}, conf.CodecParams[0].SampleRate)
	require.Equal(t, uint8(1), conf.CodecParams[0].Channels)
	require.Equal(t, []byte{camera.AudioCodecSampleRate8Khz, camera.AudioCodecSampleRate16Khz},
		codecs[1].CodecParams[0].SampleRate, "the camera list is unchanged")

	// without 16 kHz: the first rate of the camera
	conf = eldConfig([]camera.AudioCodecConfiguration{audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate24Khz)})
	require.NotNil(t, conf)
	require.Equal(t, []byte{camera.AudioCodecSampleRate24Khz}, conf.CodecParams[0].SampleRate)

	require.Nil(t, eldConfig([]camera.AudioCodecConfiguration{audioEntry(camera.AudioCodecTypeOpus, camera.AudioCodecSampleRate16Khz)}))
	require.Nil(t, eldConfig([]camera.AudioCodecConfiguration{{CodecType: camera.AudioCodecTypeAACELD}}))
}

func TestBackchannelConfig(t *testing.T) {
	codecs := []camera.AudioCodecConfiguration{audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz)}

	// AAC-ELD offered: Start requests AAC-ELD 16 kHz from the camera
	client := &Client{backchannelCodec: core.CodecELD}
	client.audioConfig.Codecs = codecs
	conf := client.backchannelConfig()
	require.NotNil(t, conf)
	require.Equal(t, byte(camera.AudioCodecTypeAACELD), conf.CodecType)

	// Opus offered: the camera Opus entry, as before
	opus := []camera.AudioCodecConfiguration{codecs[0], audioEntry(camera.AudioCodecTypeOpus, camera.AudioCodecSampleRate16Khz)}
	client = &Client{backchannelCodec: core.CodecOpus}
	client.audioConfig.Codecs = opus
	require.Same(t, &opus[1], client.backchannelConfig())
}

func TestStartBackchannelELD(t *testing.T) {
	client, _ := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)
	require.NotNil(t, client.txSession.Load())
	require.Equal(t, uint32(16000), client.txClockRate.Load())

	// a camera with Opus (Circle View) whose stream runs in AAC-ELD: no two-way audio
	other, _ := newTestELDClient(t)
	other.backchannelCodec = core.CodecOpus
	entry := audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz)
	other.startBackchannel(trackToAudio(nil, &entry))
	require.Nil(t, other.txSession.Load())
}

func TestELDBackchannelAddTrack(t *testing.T) {
	client, cam := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)

	media, track1 := newELDTrack()
	require.NoError(t, client.AddTrack(media, nil, track1))
	media, track2 := newELDTrack()
	require.NoError(t, client.AddTrack(media, nil, track2))
	require.Len(t, client.Senders, 1) // single sender for all consumers

	frame := []byte{0xA1, 0xA2, 0xA3}
	track2.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: eldPayload(frame)})
	require.Equal(t, cameraPayload(frame), cam.read().Payload)

	// an Opus track on a client that offers AAC-ELD
	media, opus := newTestTrack()
	require.Error(t, client.AddTrack(media, nil, opus))
	require.Len(t, client.Senders, 1)

	// an AAC-ELD track on a client that offers Opus, or nothing
	media, eld := newELDTrack()
	require.Error(t, (&Client{backchannelCodec: core.CodecOpus}).AddTrack(media, nil, eld))
	require.Error(t, (&Client{}).AddTrack(media, nil, eld))

	// raw AAC-ELD frames, without RTP: no AU headers to read
	raw := core.NewReceiver(media, &core.Codec{Name: core.CodecELD, ClockRate: 16000, Channels: 1, PayloadType: core.PayloadTypeRAW})
	fresh, _ := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)
	require.Error(t, fresh.AddTrack(media, nil, raw))
	require.Empty(t, fresh.Senders)
}

func TestELDBackchannelHandler(t *testing.T) {
	client, cam := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)

	now := time.Unix(1_000_000, 0)
	handler := client.eldBackchannelHandler(func() time.Time { return now }, 16000)

	frames := [][]byte{{0xA1, 0xA2, 0xA3}, {0xB1, 0xB2}, {0xC1}, {0xD1, 0xD2, 0xD3, 0xD4}, {0xE1}, {0xF1, 0xF2}, {0x11}, {0x22, 0x33}}
	send := func(ts uint32, f ...[]byte) {
		handler(&rtp.Packet{Header: rtp.Header{Version: 2, Marker: true, SequenceNumber: 7, Timestamp: ts}, Payload: eldPayload(f...)})
	}

	send(1000, frames[0])
	now = now.Add(30 * time.Millisecond)
	send(1480, frames[1])
	now = now.Add(30 * time.Millisecond)
	send(1960, frames[2], frames[3]) // two frames in one packet (ffmpeg without -muxdelay 0)
	now = now.Add(2 * time.Second)
	send(5000, frames[4]) // a new talk spurt, the consumer timestamps restarted
	now = now.Add(30 * time.Millisecond)
	send(5480, frames[5])
	// consumer timestamps that jump without a silence (a new ffmpeg within 500 ms): backward, then more
	// than 1 s forward; each is a new talk spurt that goes on from the real time elapsed
	now = now.Add(30 * time.Millisecond)
	send(100, frames[6])
	now = now.Add(30 * time.Millisecond)
	send(20100, frames[7])

	var packets []*rtp.Packet
	for range frames {
		packets = append(packets, cam.read())
	}

	seq0 := packets[0].SequenceNumber
	for i, p := range packets {
		require.Equal(t, uint8(110), p.PayloadType)
		require.Equal(t, uint32(1234), p.SSRC)
		require.Equal(t, seq0+uint16(i), p.SequenceNumber, "packet %d: one sequence for the whole session", i)
		require.True(t, p.Marker, "packet %d: each packet carries a whole frame (RFC 3640)", i)
		require.Equal(t, cameraPayload(frames[i]), p.Payload, "packet %d: one frame per packet", i)
	}

	// 480 samples a frame; then 2 s of real time since the last frame: 1440 + 2000 * 16;
	// then each jump goes on 30 ms (480 samples) after the last frame
	require.Equal(t, []uint32{0, 480, 960, 1440, 33440, 33920, 34400, 34880}, timestamps(packets))

	// stopped stream: nothing is sent anymore
	require.NoError(t, client.Stop())
	send(5960, frames[0])
	cam.requireNothing()
}

func TestELDBackchannelMalformed(t *testing.T) {
	client, cam := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)
	handler := client.eldBackchannelHandler(time.Now, 16000)

	truncated := eldPayload([]byte{0xA1}, []byte{0xB1, 0xB2, 0xB3, 0xB4, 0xB5})
	truncated = truncated[:len(truncated)-2] // the second frame goes past the end

	for name, payload := range map[string][]byte{
		"empty":                     {},
		"one byte":                  {0x00},
		"headers cut":               {0x00, 0x10, 0x00},
		"no AU header":              {0x00, 0x00, 0xA1},
		"8 bits of AU headers":      {0x00, 0x08, 0x18, 0xA1},
		"frame past the end":        {0x00, 0x10, 0x00, 0x50, 0xA1},
		"empty frame":               {0x00, 0x10, 0x00, 0x00},
		"second frame past the end": truncated,
	} {
		require.NotPanics(t, func() {
			handler(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: payload})
		}, name)
	}
	cam.requireNothing()

	// a stream at 24 kHz for a track at 16 kHz: the frames would play at the wrong speed
	client24, cam24 := newTestELDBackchannel(t, camera.AudioCodecSampleRate24Khz)
	client24.eldBackchannelHandler(time.Now, 16000)(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: eldPayload([]byte{0xA1})})
	cam24.requireNothing()
}

func TestELDBackchannelJoinsRunningStream(t *testing.T) {
	// the stream was started by an AAC-ELD audio reader (g4_nvr): Start chose the reader codec
	client, cam := newTestELDClient(t)
	entry := audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz)
	client.startBackchannel(trackToAudio(core.NewReceiver(nil, eld16k), &entry))

	// a backchannel consumer arrives while it runs
	media, track := newELDTrack()
	require.NoError(t, client.AddTrack(media, nil, track))
	frame := []byte{0xA1, 0xA2}
	track.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: eldPayload(frame)})
	require.Equal(t, cameraPayload(frame), cam.read().Payload)
}

func TestELDBackchannelTrackBeforeStart(t *testing.T) {
	// after a reconnection, streams.Producer gives the track back to the new client before Start
	client, cam := newTestELDClient(t)
	client.audioConfig.Codecs = []camera.AudioCodecConfiguration{audioEntry(camera.AudioCodecTypeAACELD, camera.AudioCodecSampleRate16Khz)}

	media, track := newELDTrack()
	require.NoError(t, client.AddTrack(media, nil, track))

	// Start with two-way audio alone: the backchannel decides the stream audio
	conf := client.backchannelConfig()
	require.NotNil(t, conf)
	client.startBackchannel(trackToAudio(nil, conf))

	frame := []byte{0xA1, 0xA2}
	track.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: eldPayload(frame)})
	require.Equal(t, cameraPayload(frame), cam.read().Payload)
}

// A producer that groups frames (ffmpeg without -muxdelay 0) sends n frames every n × 30 ms: the gap
// between packets is audio, not silence. Only the time beyond the frames of a packet is a silence.
func TestELDBackchannelGroupedFrames(t *testing.T) {
	client, cam := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)

	now := time.Unix(1_000_000, 0)
	handler := client.eldBackchannelHandler(func() time.Time { return now }, 16000)

	const n = 20
	frames := func(first int) [][]byte {
		var f [][]byte
		for i := 0; i < n; i++ {
			f = append(f, []byte{byte(first + i)})
		}
		return f
	}
	send := func(ts uint32, f [][]byte) {
		handler(&rtp.Packet{Header: rtp.Header{Version: 2, Marker: true, Timestamp: ts}, Payload: eldPayload(f...)})
	}

	send(1000, frames(0))
	now = now.Add(n * 30 * time.Millisecond) // continuous audio: 600 ms of frames, no silence
	send(1000+n*480, frames(n))
	now = now.Add(n*30*time.Millisecond + time.Second) // the frames of the packet, then 1 s of silence
	send(1000+2*n*480, frames(2*n))

	var packets []*rtp.Packet
	for i := 0; i < 3*n; i++ {
		packets = append(packets, cam.read())
	}

	var want []uint32
	for i := 0; i < 2*n; i++ {
		want = append(want, uint32(i*480)) // continuous across the first two packets
	}
	for i := 0; i < n; i++ {
		want = append(want, uint32((2*n-1)*480+480+16000+i*480)) // last frame, 30 ms, then 1 s of silence
	}
	require.Equal(t, want, timestamps(packets))

	seq0 := packets[0].SequenceNumber
	for i, p := range packets {
		require.Equal(t, seq0+uint16(i), p.SequenceNumber)
		require.Equal(t, cameraPayload([]byte{byte(i)}), p.Payload)
	}
}
