package homekit

import (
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
	return nil, ""
}

// eldBackchannelMedia returns the sendonly AAC-ELD media of a camera with a speaker: one codec
// per sample rate of its AAC-ELD entry. Nil without a speaker or without AAC-ELD.
func eldBackchannelMedia(acc *hap.Accessory, codecs []camera.AudioCodecConfiguration) *core.Media {
	return nil
}

// eldConfig returns a copy of the camera AAC-ELD entry with one sample rate, 16 kHz if the
// camera offers it: the stream audio when two-way audio alone decides it. Nil without AAC-ELD.
func eldConfig(codecs []camera.AudioCodecConfiguration) *camera.AudioCodecConfiguration {
	return nil
}

// eldBackchannelHandler rewrites the consumer RTP packets (MPEG4-GENERIC, AAC-hbr) for the camera.
func (c *Client) eldBackchannelHandler(now func() time.Time, inClockRate uint32) core.HandlerFunc {
	return func(packet *rtp.Packet) {}
}

// backchannelConfig is the stream audio Start requests when two-way audio alone needs audio:
// the camera entry of the offered backchannel codec.
func (c *Client) backchannelConfig() *camera.AudioCodecConfiguration {
	return opusConfig(c.audioConfig.Codecs)
}
