package homekit

import (
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
)

const (
	TimeoutMin = 2 * time.Second   // shorter waits are refused by the stream option
	TimeoutMax = 120 * time.Second // longer waits too
)

// StreamEnd describes the end of a started HomeKit stream (Start returns): why, and
// what the camera sent until then. A stream ends when no packet came for Timeout, or
// when the producer stops. The counters tell a camera that stopped sending (no packet,
// RTCP still coming or not) from packets go2rtc dropped (rejected, unknown SSRC).
type StreamEnd struct {
	Stopped bool          // the producer was stopped; otherwise no packet came for Timeout
	Timeout time.Duration // the wait for a packet in use
	Length  time.Duration // from the stream start to its end

	Video, Audio int64         // RTP packets received
	FirstVideo   time.Duration // after the stream start, -1: none
	LastVideo    time.Duration // age of the last video packet at the end, -1: none

	RTCP     int64 // RTCP packets received, video and audio sessions
	Rejected int64 // RTP packets of the two sessions that failed to decrypt or to parse

	Drops srtp.Drops // dropped by the SRTP server during the stream, for the whole server (all cameras)

	Service  uint64 // iid of the streaming service in use
	Statuses string // streaming status of every streaming service at the setup, "<iid>:<status> …"

	// sender reports of the camera, by session: how many, and the packets it says it sent
	// in the last one (cumulative since the camera started the RTP stream)
	VideoReports, AudioReports int64
	VideoSent, AudioSent       uint32

	Running bool // a periodic report of a running stream, not its end

	AudioSilent time.Duration // the stream was ended by AudioWatch: no camera audio for this long

	// Unknown: SSRCs no session expected, seen during the stream, the most packets first,
	// at most maxUnknownReported (the table is for the whole server: all cameras)
	Unknown []srtp.UnknownSSRC
}

const maxUnknownReported = 3

// StreamStart describes a stream the camera agreed to send (Start, after the setup)
type StreamStart struct {
	Service       uint64      // iid of the streaming service in use
	Statuses      string      // streaming status of every streaming service at the setup
	Width, Height uint16      // video resolution requested
	Audio         *core.Codec // audio the camera sends, nil: none
	AudioReader   bool        // a reader of the audio was there at the start
}

// reports fills the sender reports of the camera.
func (e *StreamEnd) reports(video, audio *srtp.Session) {
	e.VideoReports, e.VideoSent = video.SenderReports.Load(), video.SentPackets.Load()
	e.AudioReports, e.AudioSent = audio.SenderReports.Load(), audio.SentPackets.Load()
}

// endStreamWait bounds the end command: a camera that does not answer must not hold the stop.
var endStreamWait = 2 * time.Second

// endStream asks the camera to end the stream session, if one was set up, waiting at most
// endStreamWait. Past the wait the connection closes anyway, which ends a request left waiting.
func (c *Client) endStream() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.hapMu.Lock()
		defer c.hapMu.Unlock()
		if c.closeStream != nil {
			_ = c.closeStream()
			c.closeStream = nil // once
		}
	}()
	select {
	case <-done:
	case <-time.After(endStreamWait):
	}
}

// EndStream asks the camera to end the stream session now, once, waiting at most
// endStreamWait: when go2rtc exits, whatever #endsession says.
func (c *Client) EndStream() {
	c.endStream()
}

// timeout is the wait for a packet before the stream ends.
func (c *Client) timeout() time.Duration {
	if c.Timeout > 0 {
		return c.Timeout
	}
	return core.ConnDeadline
}

// streamStats counts the packets of a started stream, from the SRTP server goroutine.
type streamStats struct {
	start      time.Time
	video      atomic.Int64
	audio      atomic.Int64
	firstVideo atomic.Int64 // nanoseconds after start, 0: none yet
	lastVideo  atomic.Int64 // nanoseconds after start, 0: none yet
}

func newStreamStats(start time.Time) *streamStats {
	return &streamStats{start: start}
}

func (s *streamStats) onVideo(t time.Time) {
	s.video.Add(1)
	d := int64(t.Sub(s.start))
	if d <= 0 {
		d = 1 // a packet at the start time still counts
	}
	s.firstVideo.CompareAndSwap(0, d)
	s.lastVideo.Store(d)
}

func (s *streamStats) onAudio() {
	s.audio.Add(1)
}

// end returns the stream end at time t. The drops are the difference between the server
// counters at the start and at the end; the last unknown SSRC or type only if some came.
func (s *streamStats) end(t time.Time, stopped bool, timeout time.Duration, before, after srtp.Drops, rtcp, rejected int64) StreamEnd {
	end := StreamEnd{
		Stopped:    stopped,
		Timeout:    timeout,
		Length:     t.Sub(s.start),
		Video:      s.video.Load(),
		Audio:      s.audio.Load(),
		FirstVideo: -1,
		LastVideo:  -1,
		RTCP:       rtcp,
		Rejected:   rejected,
		Drops: srtp.Drops{
			UnknownSSRC: after.UnknownSSRC - before.UnknownSSRC,
			OtherType:   after.OtherType - before.OtherType,
		},
	}
	if first := s.firstVideo.Load(); first > 0 {
		end.FirstVideo = time.Duration(first)
		end.LastVideo = end.Length - time.Duration(s.lastVideo.Load())
	}
	if end.Drops.UnknownSSRC > 0 {
		end.Drops.LastUnknownSSRC = after.LastUnknownSSRC
	}
	if end.Drops.OtherType > 0 {
		end.Drops.LastOtherType = after.LastOtherType
	}
	return end
}
