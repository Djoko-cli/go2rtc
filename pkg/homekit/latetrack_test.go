package homekit

import (
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

var eld16k = &core.Codec{Name: core.CodecELD, ClockRate: 16000, Channels: 1}

// listen returns a channel that receives the sequence number of each packet written to the receiver
func listen(receiver *core.Receiver) <-chan uint16 {
	ch := make(chan uint16, 64)
	sender := core.NewSender(nil, receiver.Codec)
	sender.Output = func(packet *core.Packet) { ch <- packet.SequenceNumber }
	sender.HandleRTP(receiver)
	return ch
}

func next(t *testing.T, ch <-chan uint16) uint16 {
	t.Helper()
	select {
	case seq := <-ch:
		return seq
	case <-time.After(time.Second):
		t.Fatal("no packet reached the receiver")
		return 0
	}
}

func none(t *testing.T, ch <-chan uint16) {
	t.Helper()
	select {
	case seq := <-ch:
		t.Fatalf("unexpected packet %d reached the receiver", seq)
	case <-time.After(50 * time.Millisecond):
	}
}

func packet(seq uint16) *rtp.Packet {
	return &rtp.Packet{Header: rtp.Header{SequenceNumber: seq}, Payload: []byte{1}}
}

func TestNegotiatedAudio(t *testing.T) {
	codec := negotiatedAudio(&camera.AudioCodecConfiguration{
		CodecType:   camera.AudioCodecTypeAACELD,
		CodecParams: []camera.AudioCodecParameters{{Channels: 1, SampleRate: []byte{camera.AudioCodecSampleRate16Khz}}},
	})
	require.Equal(t, core.CodecELD, codec.Name)
	require.Equal(t, uint32(16000), codec.ClockRate)
	require.Equal(t, uint8(1), codec.Channels)

	require.Nil(t, negotiatedAudio(nil))
	require.Nil(t, negotiatedAudio(&camera.AudioCodecConfiguration{CodecType: 99,
		CodecParams: []camera.AudioCodecParameters{{SampleRate: []byte{0}}}}))
}

func TestLateTrackWritesOnlyOnceAttached(t *testing.T) {
	var slot lateTrack
	require.False(t, slot.write(packet(1)), "no receiver yet")

	receiver := core.NewReceiver(nil, eld16k)
	ch := listen(receiver)

	slot.live(eld16k)
	require.True(t, slot.attach(receiver))
	require.True(t, slot.write(packet(2)))
	require.Equal(t, uint16(2), next(t, ch))
}

func TestLateTrackRefusals(t *testing.T) {
	var slot lateTrack
	receiver := core.NewReceiver(nil, eld16k)

	require.False(t, slot.attach(receiver), "stream not started: nothing to attach to")

	slot.live(eld16k)
	other := core.NewReceiver(nil, &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2})
	require.False(t, slot.attach(other), "codec the camera does not send")
	rate := core.NewReceiver(nil, &core.Codec{Name: core.CodecELD, ClockRate: 24000, Channels: 1})
	require.False(t, slot.attach(rate), "clock rate the camera does not send")

	require.True(t, slot.attach(receiver))
	second := core.NewReceiver(nil, eld16k)
	require.False(t, slot.attach(second), "first receiver keeps the audio")

	slot.live(nil) // stream ended
	require.False(t, slot.write(packet(3)), "ended stream writes nothing")
	require.False(t, slot.attach(second), "ended stream attaches nothing")
}

func TestLateTrackStartsWithTrack(t *testing.T) {
	var slot lateTrack
	receiver := core.NewReceiver(nil, eld16k)
	ch := listen(receiver)

	slot.start(eld16k, receiver) // the reader was there when the stream started
	require.True(t, slot.write(packet(4)))
	require.Equal(t, uint16(4), next(t, ch))
	require.False(t, slot.attach(core.NewReceiver(nil, eld16k)))
}

// a reader that asks for audio while the stream runs gets the camera audio (Start had no audio track)
func TestClientLateAudioTrack(t *testing.T) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{eld16k}}
	c := &Client{}
	c.Medias = []*core.Media{media}

	c.audio.start(eld16k, nil) // stream started by a video reader only
	require.False(t, c.audio.write(packet(5)))

	receiver, err := c.GetTrack(media, eld16k)
	require.NoError(t, err)
	ch := listen(receiver)

	require.True(t, c.audio.write(packet(6)))
	require.Equal(t, uint16(6), next(t, ch))
	none(t, ch)

	same, err := c.GetTrack(media, eld16k)
	require.NoError(t, err)
	require.Same(t, receiver, same, "a second reader shares the receiver")
}

// before Start, GetTrack only adds the receiver: Start picks it
func TestClientTrackBeforeStart(t *testing.T) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{eld16k}}
	c := &Client{}

	receiver, err := c.GetTrack(media, eld16k)
	require.NoError(t, err)
	require.False(t, c.audio.write(packet(7)))
	require.Same(t, receiver, c.trackByKind(core.KindAudio))
}

// readers that arrive while the camera audio flows: no race, one receiver keeps the audio
func TestClientLateAudioConcurrent(t *testing.T) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{eld16k}}
	c := &Client{}
	c.audio.start(eld16k, nil)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for seq := uint16(0); ; seq++ {
			select {
			case <-stop:
				return
			default:
				c.audio.write(packet(seq))
			}
		}
	}()

	var receivers [8]*core.Receiver
	var readers sync.WaitGroup
	for i := range receivers {
		readers.Add(1)
		go func(i int) {
			defer readers.Done()
			receivers[i], _ = c.GetTrack(media, eld16k)
		}(i)
	}
	readers.Wait()
	close(stop)
	wg.Wait()

	for _, r := range receivers {
		require.Same(t, receivers[0], r)
	}
	require.Len(t, c.Receivers, 1)
}

func TestClientLateAudioReaderIsReported(t *testing.T) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{eld16k}}
	var reported []string
	c := &Client{OnAudioReader: func(codec *core.Codec) { reported = append(reported, codec.Name) }}

	_, err := c.GetTrack(media, eld16k) // before the stream: Start picks it, nothing to report
	require.NoError(t, err)
	require.Empty(t, reported)

	late := &Client{OnAudioReader: func(codec *core.Codec) { reported = append(reported, codec.Name) }}
	late.audio.start(eld16k, nil)
	_, err = late.GetTrack(media, eld16k)
	require.NoError(t, err)
	_, err = late.GetTrack(media, eld16k) // same receiver: reported once
	require.NoError(t, err)
	require.Equal(t, []string{core.CodecELD}, reported)
}
