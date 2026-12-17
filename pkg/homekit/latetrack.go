package homekit

import (
	"sync"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/pion/rtp"
)

// lateTrack routes the camera packets of one kind to the receiver of the first reader that
// asked for it, whether it asked before Start or while the stream runs. Start chooses the
// tracks once; without this, a stream opened by a video reader alone negotiates the camera
// audio (the camera sends it) but drops it for every audio reader that comes later.
type lateTrack struct {
	mu       sync.Mutex
	codec    *core.Codec // what the camera sends in the started stream, nil when not started
	receiver *core.Receiver
}

// start: the stream starts with the codec the camera will send and the receiver Start chose (or nil)
func (s *lateTrack) start(codec *core.Codec, receiver *core.Receiver) {
	s.mu.Lock()
	s.codec, s.receiver = codec, receiver
	s.mu.Unlock()
}

// live sets the codec of the running stream, nil when it ends: the receiver is forgotten
func (s *lateTrack) live(codec *core.Codec) {
	s.mu.Lock()
	s.codec = codec
	if codec == nil {
		s.receiver = nil
	}
	s.mu.Unlock()
}

// attach gives the camera packets to a reader that arrives while the stream runs, if there is
// none yet and its codec is the one the camera sends
func (s *lateTrack) attach(receiver *core.Receiver) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.codec == nil || s.receiver != nil || !sameCodec(s.codec, receiver.Codec) {
		return false
	}
	s.receiver = receiver
	return true
}

// write sends a camera packet to the receiver, false when there is none
func (s *lateTrack) write(packet *rtp.Packet) bool {
	s.mu.Lock()
	receiver := s.receiver
	s.mu.Unlock()

	if receiver == nil {
		return false
	}
	receiver.WriteRTP(packet)
	return true
}

func sameCodec(a, b *core.Codec) bool {
	return a.Name == b.Name && a.ClockRate == b.ClockRate
}

// negotiatedAudio is the codec of the audio the camera sends for the selected configuration,
// nil if go2rtc does not know it
func negotiatedAudio(conf *camera.AudioCodecConfiguration) *core.Codec {
	if conf == nil || len(conf.CodecParams) == 0 || len(conf.CodecParams[0].SampleRate) == 0 {
		return nil
	}
	if int(conf.CodecType) >= len(audioCodecs) {
		return nil
	}
	i := int(conf.CodecParams[0].SampleRate[0])
	if i >= len(audioSampleRates) {
		return nil
	}
	return &core.Codec{
		Name:      audioCodecs[conf.CodecType],
		ClockRate: audioSampleRates[i],
		Channels:  conf.CodecParams[0].Channels,
	}
}

// GetTrack adds the reader track like core.Connection; an audio reader that arrives while
// the stream runs gets the camera audio at once
func (c *Client) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.trackMu.Lock()
	defer c.trackMu.Unlock()

	receiver, err := c.Connection.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}

	if media.Direction == core.DirectionRecvonly && codec.Kind() == core.KindAudio {
		if c.audio.attach(receiver) && c.OnAudioReader != nil {
			c.OnAudioReader(receiver.Codec)
		}
	}
	return receiver, nil
}
