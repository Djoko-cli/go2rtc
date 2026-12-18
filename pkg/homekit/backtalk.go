package homekit

import (
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

// BackchannelReport describes the two-way audio of a stream: a track attached, or a talk that ended,
// with the reception reports the camera sent about it (a camera that plays our audio says it got it).
type BackchannelReport struct {
	Codec    *core.Codec // codec of the consumer track
	Attached bool        // a track was attached; the counters are zero

	Sent        int64 // packets sent to the camera during this talk
	SessionSent int64 // packets sent to the camera on the audio session of the stream

	// reception reports of the camera about the backchannel, on this session: how many, and the last values
	CameraReports    int64
	HighestSeq, Lost uint32
}

// backchannelIdle: a talk ends when no packet was sent for this long (more than the 5 s RTCP
// interval of the camera audio, so a report about the last packets can come)
var backchannelIdle = 6 * time.Second

// talkWatch follows the talks of the backchannel sender: a talk starts with the first packet after
// a silence, and ends once no packet came for backchannelIdle.
type talkWatch struct {
	mu      sync.Mutex
	session *srtp.Session // the session of the talk in progress, nil between talks
	start   int64         // its SentRTP when the talk started
	timer   *time.Timer
	stopped bool
}

// before notes the session and its sent count at the first packet of a talk
func (w *talkWatch) before(session *srtp.Session) {
	w.mu.Lock()
	if !w.stopped && w.session == nil && session != nil {
		w.session, w.start = session, session.SentRTP.Load()
	}
	w.mu.Unlock()
}

// after (re)arms the end of the talk in progress
func (w *talkWatch) after(end func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.session == nil {
		return
	}
	if w.timer == nil {
		w.timer = time.AfterFunc(backchannelIdle, end)
	} else {
		w.timer.Reset(backchannelIdle)
	}
}

// end closes the talk in progress: its session and its start count, false if none or stopped
func (w *talkWatch) end() (*srtp.Session, int64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.session == nil {
		return nil, 0, false
	}
	session, start := w.session, w.start
	w.session = nil
	return session, start, true
}

// stop: no report anymore, the timer is stopped
func (w *talkWatch) stop() {
	w.mu.Lock()
	w.stopped = true
	if w.timer != nil {
		w.timer.Stop()
	}
	w.mu.Unlock()
}

// watchTalks wraps the handler of the backchannel sender, without changing what it sends: each
// talk is reported to OnBackchannel once it ends, with the reception reports of the camera.
func (c *Client) watchTalks(handler core.HandlerFunc, codec *core.Codec) core.HandlerFunc {
	w := &talkWatch{}
	c.talk.Store(w)

	end := func() {
		session, start, ok := w.end()
		if !ok {
			return
		}
		sent := session.SentRTP.Load()
		c.OnBackchannel(BackchannelReport{
			Codec: codec, Sent: sent - start, SessionSent: sent,
			CameraReports: session.PeerReports.Load(), HighestSeq: session.PeerHighestSeq.Load(), Lost: session.PeerLost.Load(),
		})
	}

	return func(packet *rtp.Packet) {
		w.before(c.txSession.Load())
		handler(packet)
		w.after(end)
	}
}
