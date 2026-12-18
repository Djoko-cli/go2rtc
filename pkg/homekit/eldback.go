package homekit

import (
	"encoding/binary"
	"math/rand"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/pion/rtp"
)

// Two-way audio in AAC-ELD, for the HomeKit cameras that announce no Opus (Aqara G4): the
// camera plays what it receives on the audio session of the stream, in the codec of that
// session, one AAC-ELD frame of 480 samples per RTP packet (RFC 3640, AAC-hbr).

// serviceSpeaker is the HomeKit Speaker service: the camera can play two-way audio
const serviceSpeaker = "113"

// offerBackchannel returns the two-way audio media to offer and its codec name: Opus when the
// camera has it (unchanged), else AAC-ELD for a camera with a speaker; nil and "" otherwise.
func offerBackchannel(acc *hap.Accessory, codecs []camera.AudioCodecConfiguration) (*core.Media, string) {
	// Opus first, as before: the two-way audio of the cameras that have it (Logitech Circle View)
	if media := backchannelMedia(codecs); media != nil {
		return media, core.CodecOpus
	}
	if media := eldBackchannelMedia(acc, codecs); media != nil {
		return media, core.CodecELD
	}
	return nil, ""
}

// eldBackchannelMedia returns the sendonly AAC-ELD media of a camera with a speaker: one codec
// per sample rate of its AAC-ELD entry. Nil without a speaker or without AAC-ELD.
func eldBackchannelMedia(acc *hap.Accessory, codecs []camera.AudioCodecConfiguration) *core.Media {
	if acc == nil || acc.GetService(serviceSpeaker) == nil {
		return nil
	}

	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly}
	for _, codec := range codecs {
		if codec.CodecType != camera.AudioCodecTypeAACELD {
			continue
		}
		for _, param := range codec.CodecParams {
			for _, rate := range param.SampleRate {
				if int(rate) >= len(audioSampleRates) {
					continue // unknown sample rate
				}
				media.Codecs = append(media.Codecs, &core.Codec{
					Name: core.CodecELD, ClockRate: audioSampleRates[rate], Channels: param.Channels,
				})
			}
		}
	}

	if len(media.Codecs) == 0 {
		return nil
	}
	return media
}

// eldConfig returns a copy of the camera AAC-ELD entry with one sample rate, 16 kHz if the
// camera offers it: the stream audio when two-way audio alone decides it. Nil without AAC-ELD.
func eldConfig(codecs []camera.AudioCodecConfiguration) *camera.AudioCodecConfiguration {
	for _, codec := range codecs {
		if codec.CodecType != camera.AudioCodecTypeAACELD || len(codec.CodecParams) == 0 {
			continue
		}

		params := codec.CodecParams[0] // a copy: the camera list stays as it is
		var rate byte
		found := false
		for _, r := range params.SampleRate {
			if int(r) >= len(audioSampleRates) {
				continue // unknown sample rate
			}
			if !found || r == camera.AudioCodecSampleRate16Khz {
				rate, found = r, true
			}
		}
		if !found {
			continue
		}

		params.SampleRate = []byte{rate}
		return &camera.AudioCodecConfiguration{
			CodecType:   codec.CodecType,
			CodecParams: []camera.AudioCodecParameters{params},
		}
	}
	return nil
}

// backchannelConfig is the stream audio Start requests when two-way audio alone needs audio:
// the camera entry of the offered backchannel codec.
func (c *Client) backchannelConfig() *camera.AudioCodecConfiguration {
	if c.backchannelCodec == core.CodecELD {
		return eldConfig(c.audioConfig.Codecs)
	}
	return opusConfig(c.audioConfig.Codecs)
}

// eldFrames splits an RTP payload in AAC-hbr mode (RFC 3640: the AU headers length in bits,
// then 16-bit AU headers, 13 bits of size and 3 of index) into its frames. Nil when it is
// malformed: no AU header, headers or frames past the payload, or an empty frame.
func eldFrames(payload []byte) [][]byte {
	if len(payload) < 4 {
		return nil
	}

	bits := binary.BigEndian.Uint16(payload)
	if bits == 0 || bits%16 != 0 {
		return nil
	}

	n := int(bits / 16)
	data := 2 + 2*n
	if len(payload) < data {
		return nil
	}

	frames := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		size := int(binary.BigEndian.Uint16(payload[2+2*i:]) >> 3)
		if size == 0 || data+size > len(payload) {
			return nil
		}
		frames = append(frames, payload[data:data+size])
		data += size
	}
	return frames
}

// eldBackchannelHandler rewrites the consumer RTP packets (MPEG4-GENERIC, AAC-hbr) for the camera:
// one frame per packet with its AU header, marker on every packet (each carries a whole frame,
// RFC 3640), continuous RTP sequence, timestamps continuous across talk spurts like the Opus
// backchannel. A silence is the time between two packets beyond the audio of their frames: a
// producer that groups n frames sends them every n × 30 ms. The consumer clock rate must be the
// camera one: frames at another sample rate would play at the wrong speed.
func (c *Client) eldBackchannelHandler(now func() time.Time, inClockRate uint32) core.HandlerFunc {
	seq := uint16(rand.Uint32())

	var started bool
	var inBase, inLast, outBase, outLast uint32
	var lastTime time.Time

	return func(packet *rtp.Packet) {
		session := c.txSession.Load()
		if session == nil {
			return // stream not started or already stopped
		}

		rate := c.txClockRate.Load()
		if rate != inClockRate {
			return
		}

		frames := eldFrames(packet.Payload)
		if frames == nil {
			return
		}

		t := now()

		// the silence before this packet: the time since the last one, less the audio of its frames
		var silence time.Duration
		if started {
			frameTime := time.Duration(eldFrameSamples) * time.Second / time.Duration(rate)
			if silence = t.Sub(lastTime) - time.Duration(len(frames))*frameTime; silence < 0 {
				silence = 0
			}
		}

		for i, frame := range frames {
			in := packet.Timestamp + uint32(i)*eldFrameSamples

			// new spurt: first frame, silence before the packet, or jump (backward or more than 1 s) in
			// consumer timestamps
			spurt := !started || (i == 0 && silence > backchannelSpurtGap) || in-inLast > inClockRate
			if spurt {
				if started {
					// continue the camera clock after the last frame, with the silence in real time
					var gap uint32
					if i == 0 {
						gap = uint32(uint64(silence/time.Millisecond) * uint64(rate) / 1000)
					}
					outBase = outLast + eldFrameSamples + gap
				}
				inBase = in
				started = true
			}

			out := outBase + (in - inBase) // same clock rate on both sides

			payload := make([]byte, 4+len(frame))
			payload[1] = 16 // AU headers length in bits: one header
			binary.BigEndian.PutUint16(payload[2:], uint16(len(frame))<<3)
			copy(payload[4:], frame)

			clone := rtp.Packet{
				Header: rtp.Header{
					Version:        2,
					Marker:         true,
					SequenceNumber: seq,
					Timestamp:      out,
				},
				Payload: payload,
			}

			seq++
			inLast, outLast, lastTime = in, out, t

			if n, err := session.WriteRTP(&clone); err == nil {
				c.Send += n
			}
		}
	}
}
