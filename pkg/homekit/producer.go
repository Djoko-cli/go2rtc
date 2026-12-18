package homekit

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

// Deprecated: rename to Producer
type Client struct {
	core.Connection

	hap  *hap.Client
	srtp *srtp.Server

	videoConfig camera.SupportedVideoStreamConfiguration
	audioConfig camera.SupportedAudioStreamConfiguration

	videoSession *srtp.Session
	audioSession *srtp.Session

	stream *camera.Stream

	// audio: the camera audio of the started stream goes to the first audio reader, even one
	// that arrives after Start (a stream opened by a video reader alone still gets its audio)
	audio   lateTrack
	trackMu sync.Mutex // c.Receivers between GetTrack and Start

	// two-way audio: one sender for all consumers, audio session and its clock rate while started
	backchannel   *core.Sender
	backchannelMu sync.Mutex
	txSession     atomic.Pointer[srtp.Session]
	txClockRate   atomic.Uint32
	// codec of the offered two-way audio media, set by GetMedias: core.CodecOpus, core.CodecELD
	// (a camera without Opus that has a speaker), or "" when none is offered
	backchannelCodec string
	talk             atomic.Pointer[talkWatch] // the talks of the backchannel sender, when OnBackchannel is set

	Backchannel bool `json:"-"` // offer two-way audio, if the camera supports Opus, or AAC-ELD only with a speaker

	MaxWidth  int `json:"-"`
	MaxHeight int `json:"-"`
	Bitrate   int `json:"-"` // in bits/s

	Timeout time.Duration `json:"-"` // wait for a packet before the stream ends, 0: core.ConnDeadline
	// AudioWatch: end the stream when the camera audio (packets and sender reports) has not moved
	// for this long while the stream runs, so that a new stream brings it back; 0: off
	AudioWatch time.Duration       `json:"-"`
	OnEnd      func(end StreamEnd) `json:"-"` // each end of a started stream

	OnStart func(start StreamStart) `json:"-"` // each stream the camera agreed to send
	// OnBackchannel: two-way audio, each track attached, then each talk once no packet was sent for
	// backchannelIdle, with what the camera says it received
	OnBackchannel func(report BackchannelReport) `json:"-"`
	OnAudioReader func(codec *core.Codec)        `json:"-"` // an audio reader joined a running stream

	StatsEvery time.Duration         `json:"-"` // period of OnStats while the stream runs, 0: off
	OnStats    func(stats StreamEnd) `json:"-"` // the counters of the running stream, Running set

	// EndSession: when the producer stops, ask the camera to end the stream session
	// (Selected RTP Stream Configuration, command end) before closing the HAP connection
	EndSession  bool         `json:"-"`
	OnStop      func()       `json:"-"` // each Stop
	closeStream func() error // the end command of the started stream, nil before; under hapMu

	// hapMu serializes the requests on the HAP connection between the producer, the
	// background goroutine and Stop: Do pairs answers with requests by their order only
	hapMu sync.Mutex

	// motion: subscription to the camera Motion Detected notifications
	Motion   bool                               `json:"-"` // subscribe when the stream starts
	OnMotion func(state MotionState, err error) `json:"-"` // every change, then MotionUnknown

	motionAID      uint64
	motionIID      uint64 // 0: no Motion Detected characteristic
	motionMu       sync.Mutex
	motionNotified bool // a notification has been reported: the initial read is stale

	// doorbell: subscription to the camera doorbell button
	Doorbell   bool                                 `json:"-"` // subscribe when the stream starts
	OnDoorbell func(state DoorbellState, err error) `json:"-"` // DoorbellSubscribed, then DoorbellUnknown
	OnPress    func(press DoorbellPress)            `json:"-"` // every press

	doorbellAID  uint64
	doorbellIID  uint64 // 0: no doorbell button
	doorbellMu   sync.Mutex
	eventsClosed bool // the events listener has stopped, under doorbellMu

	listenOnce sync.Once // one events listener for the motion and the doorbell

	// keep-alive: periodic read on the HAP connection, so the camera does not close it when idle
	KeepAlive   time.Duration   `json:"-"` // read period, 0: off
	OnKeepAlive func(err error) `json:"-"` // after each read: nil, or why it failed

	aliveAID uint64
	aliveIID uint64 // 0: no characteristic to read

	doneCh   chan struct{} // closed by Stop
	doneOnce sync.Once
	stopOnce sync.Once
}

func Dial(rawURL string, server *srtp.Server) (*Client, error) {
	conn, err := hap.Dial(rawURL)
	if err != nil {
		return nil, err
	}

	client := &Client{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "homekit",
			Protocol:   "udp",
			RemoteAddr: conn.Conn.RemoteAddr().String(),
			Source:     rawURL,
			Transport:  conn,
		},
		hap:  conn,
		srtp: server,
	}

	return client, nil
}

func (c *Client) Conn() net.Conn {
	return c.hap.Conn
}

func (c *Client) GetMedias() []*core.Media {
	if c.Medias != nil {
		return c.Medias
	}

	acc, err := c.hap.GetFirstAccessory()
	if err != nil {
		return nil
	}

	if c.Motion {
		c.motionAID, c.motionIID, _ = motionCharacteristic(acc)
	}
	if c.Doorbell {
		c.doorbellAID, c.doorbellIID, _ = doorbellCharacteristic(acc)
	}
	if c.KeepAlive > 0 {
		c.aliveAID, c.aliveIID, _ = keepAliveCharacteristic(acc)
	}

	char := acc.GetCharacter(camera.TypeSupportedVideoStreamConfiguration)
	if char == nil {
		return nil
	}
	if err = char.ReadTLV8(&c.videoConfig); err != nil {
		return nil
	}

	char = acc.GetCharacter(camera.TypeSupportedAudioStreamConfiguration)
	if char == nil {
		return nil
	}
	if err = char.ReadTLV8(&c.audioConfig); err != nil {
		return nil
	}

	c.SDP = fmt.Sprintf("%+v\n%+v", c.videoConfig, c.audioConfig)

	c.Medias = []*core.Media{
		videoToMedia(c.videoConfig.Codecs),
		audioToMedia(c.audioConfig.Codecs),
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{
				{
					Name:        core.CodecJPEG,
					ClockRate:   90000,
					PayloadType: core.PayloadTypeRAW,
				},
			},
		},
	}

	if c.Backchannel {
		if media, codec := offerBackchannel(acc, c.audioConfig.Codecs); media != nil {
			c.Medias = append(c.Medias, media)
			c.backchannelCodec = codec
		}
	}

	return c.Medias
}

// backchannelMedia - two-way audio media for cameras with an Opus audio stream
func backchannelMedia(codecs []camera.AudioCodecConfiguration) *core.Media {
	if opusConfig(codecs) == nil {
		return nil
	}
	return &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{
			{Name: core.CodecOpus, ClockRate: 48000, Channels: 2},
		},
	}
}

func opusConfig(codecs []camera.AudioCodecConfiguration) *camera.AudioCodecConfiguration {
	for i := range codecs {
		if codecs[i].CodecType == camera.AudioCodecTypeOpus {
			return &codecs[i]
		}
	}
	return nil
}

func (c *Client) Start() error {
	c.backchannelMu.Lock()
	backchannel := c.backchannel != nil
	c.backchannelMu.Unlock()

	// the tracks are chosen once, under trackMu: a reader that asks for audio later gets it from c.audio
	c.trackMu.Lock()
	if c.Receivers == nil && !backchannel {
		c.trackMu.Unlock()
		return errors.New("producer without tracks")
	}

	if c.Receivers != nil && c.Receivers[0].Codec.Name == core.CodecJPEG {
		c.trackMu.Unlock()
		return c.startMJPEG()
	}

	videoTrack := c.trackByKind(core.KindVideo)
	videoCodec := trackToVideo(videoTrack, &c.videoConfig.Codecs[0], c.MaxWidth, c.MaxHeight)

	audioTrack := c.trackByKind(core.KindAudio)
	audio0 := &c.audioConfig.Codecs[0]
	if audioTrack == nil && backchannel {
		// two-way audio only: request its codec from the camera (Opus, or AAC-ELD without Opus)
		if conf := c.backchannelConfig(); conf != nil {
			audio0 = conf
		}
	}
	audioCodec := trackToAudio(audioTrack, audio0)

	// the camera sends this audio in any case: a reader of it can come later
	audioSent := negotiatedAudio(audioCodec)
	c.audio.start(audioSent, audioTrack)
	defer c.audio.live(nil) // the stream ends: later readers wait for the next one
	c.trackMu.Unlock()

	c.videoSession = &srtp.Session{Local: c.srtpEndpoint()}
	c.audioSession = &srtp.Session{Local: c.srtpEndpoint()}

	c.hapMu.Lock()
	stream, err := camera.NewStream(c.hap, videoCodec, audioCodec, c.videoSession, c.audioSession, c.Bitrate)
	if err == nil {
		c.stream = stream
		c.closeStream = stream.Close
	}
	c.hapMu.Unlock()
	if err != nil {
		return err
	}

	// RTP params selected by NewStream, for sending audio to the camera, before AddSession (RTCP timer)
	if params := audioCodec.RTPParams; len(params) > 0 {
		c.audioSession.PayloadType = params[0].PayloadType
		c.audioSession.RTCPInterval = toDuration(params[0].RTCPInterval)
	}

	if c.OnStart != nil {
		start := StreamStart{Service: stream.ServiceIID(), Statuses: stream.Statuses, Audio: audioSent, AudioReader: audioTrack != nil}
		if attrs := videoCodec.VideoAttrs; len(attrs) > 0 {
			start.Width, start.Height = attrs[0].Width, attrs[0].Height
		}
		c.OnStart(start)
	}

	timeout := c.timeout()
	stats := newStreamStats(time.Now())
	drops := c.srtp.Drops()

	c.srtp.AddSession(c.videoSession)
	c.srtp.AddSession(c.audioSession)

	c.startBackchannel(audioCodec)

	deadline := time.NewTimer(timeout)

	if videoTrack != nil {
		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(timeout)
			videoTrack.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}
	} else if audioTrack != nil {
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(timeout)
			if c.audio.write(packet) {
				c.Recv += len(packet.Payload)
			}
		}
	} else {
		// two-way audio only: the camera video keeps the stream alive
		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(timeout)
		}
	}

	if c.audioSession.OnReadRTP == nil && audioSent != nil {
		// no audio reader yet: the camera audio goes to the first one that comes
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			if c.audio.write(packet) {
				c.Recv += len(packet.Payload)
			}
		}
	}

	if c.audioSession.OnReadRTP != nil {
		// the codec the camera sends, with or without a reader at start
		c.audioSession.OnReadRTP = audioTimekeeper(c.audioSession.OnReadRTP, audioSent, time.Now)
	}

	// count the packets as they arrive, before the timekeepers can drop some
	if handler := c.videoSession.OnReadRTP; handler != nil {
		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			stats.onVideo(time.Now())
			handler(packet)
		}
	}
	if handler := c.audioSession.OnReadRTP; handler != nil {
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			stats.onAudio()
			handler(packet)
		}
	}

	if c.Motion || c.Doorbell || c.KeepAlive > 0 {
		go c.background()
	}

	var tick <-chan time.Time
	if c.StatsEvery > 0 && c.OnStats != nil {
		ticker := time.NewTicker(c.StatsEvery)
		defer ticker.Stop()
		tick = ticker.C
	}
	// the camera audio, if it was negotiated: a stream whose audio stopped for good ends,
	// and the producer reconnects with a new stream
	var watch *audioWatch
	var watchTick <-chan time.Time
	if c.AudioWatch > 0 && audioSent != nil {
		watch = newAudioWatch(c.AudioWatch, time.Now())
		ticker := time.NewTicker(audioWatchPeriod(c.AudioWatch))
		defer ticker.Stop()
		watchTick = ticker.C
	}

	var silent bool
	for running := true; running; {
		select {
		case <-deadline.C:
			running = false
		case <-c.done():
			running = false // Stop: no need to wait for the timeout
		case <-tick:
			report := c.streamReport(stats, stream, timeout, drops, false)
			report.Running = true
			c.OnStats(report)
		case now := <-watchTick:
			if watch.silent(now, stats.audio.Load(), c.audioSession.SenderReports.Load()) {
				silent, running = true, false
			}
		}
	}

	if silent {
		c.endStream() // the camera frees the stream session before the new one
	}

	if c.OnEnd != nil {
		stopped := false
		select {
		case <-c.done():
			stopped = true
		default:
		}
		end := c.streamReport(stats, stream, timeout, drops, stopped)
		if silent {
			end.AudioSilent = c.AudioWatch
		}
		c.OnEnd(end)
	}

	return nil
}

// streamReport gathers the counters of the started stream, now.
func (c *Client) streamReport(stats *streamStats, stream *camera.Stream, timeout time.Duration, drops srtp.Drops, stopped bool) StreamEnd {
	end := stats.end(time.Now(), stopped, timeout, drops, c.srtp.Drops(),
		c.videoSession.ReceivedRTCP.Load()+c.audioSession.ReceivedRTCP.Load(),
		c.videoSession.RejectedRTP.Load()+c.audioSession.RejectedRTP.Load())
	end.Service, end.Statuses = stream.ServiceIID(), stream.Statuses
	end.reports(c.videoSession, c.audioSession)
	end.Unknown = c.srtp.UnknownSince(stats.start)
	if len(end.Unknown) > maxUnknownReported {
		end.Unknown = end.Unknown[:maxUnknownReported]
	}
	return end
}

// AddTrack - backchannel: sends the consumer audio to the camera speaker
// over the audio session of the started stream: Opus, or AAC-ELD (RTP) when the client offers it.
func (c *Client) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	switch track.Codec.Name {
	case core.CodecOpus:
		if c.backchannelCodec == core.CodecELD {
			return errors.New("homekit: unsupported backchannel codec: " + track.Codec.Name)
		}
	case core.CodecELD:
		if c.backchannelCodec != core.CodecELD || !track.Codec.IsRTP() {
			return errors.New("homekit: unsupported backchannel codec: " + track.Codec.String())
		}
	default:
		return errors.New("homekit: unsupported backchannel codec: " + track.Codec.Name)
	}

	c.backchannelMu.Lock()
	defer c.backchannelMu.Unlock()

	if c.backchannel == nil {
		c.backchannel = core.NewSender(media, track.Codec)
		if track.Codec.Name == core.CodecELD {
			c.backchannel.Handler = c.eldBackchannelHandler(time.Now, track.Codec.ClockRate)
		} else {
			c.backchannel.Handler = c.backchannelHandler(time.Now)
		}
		if c.OnBackchannel != nil {
			c.backchannel.Handler = c.watchTalks(c.backchannel.Handler, track.Codec)
		}
		c.Senders = append(c.Senders, c.backchannel)
	}

	c.backchannel.HandleRTP(track)
	if c.OnBackchannel != nil {
		c.OnBackchannel(BackchannelReport{Codec: track.Codec, Attached: true})
	}
	return nil
}

// startBackchannel enables sending, if the audio session uses Opus, or AAC-ELD when the client
// offers it, and was added to the SRTP server
func (c *Client) startBackchannel(audioCodec *camera.AudioCodecConfiguration) {
	eld := audioCodec.CodecType == camera.AudioCodecTypeAACELD && c.backchannelCodec == core.CodecELD
	if audioCodec.CodecType != camera.AudioCodecTypeOpus && !eld {
		return
	}

	i := int(audioCodec.CodecParams[0].SampleRate[0])
	if i >= len(audioSampleRates) {
		return
	}

	if c.srtp.GetSession(c.audioSession.Remote.SSRC) != c.audioSession {
		return // AddSession failed
	}

	c.txClockRate.Store(audioSampleRates[i])
	c.txSession.Store(c.audioSession)
}

// gap in the consumer audio after which a new talk spurt starts
const backchannelSpurtGap = 500 * time.Millisecond

// backchannelHandler rewrites the consumer packets for the camera: continuous RTP sequence,
// timestamps rescaled to the camera clock rate and continuous across talk spurts,
// marker on the first packet of a spurt.
func (c *Client) backchannelHandler(now func() time.Time) core.HandlerFunc {
	const inClockRate = 48000 // RTP clock rate for Opus is always 48000 (RFC 7587)

	seq := uint16(rand.Uint32())

	var started bool
	var inBase, inLast, outBase, outLast uint32
	var lastTime time.Time

	return func(packet *rtp.Packet) {
		session := c.txSession.Load()
		if session == nil || len(packet.Payload) == 0 {
			return // stream not started, already stopped or empty packet
		}

		rate := uint64(c.txClockRate.Load())
		t := now()

		// new spurt: first packet, silence or jump (backward or more than 1 s) in consumer timestamps
		spurt := !started || t.Sub(lastTime) > backchannelSpurtGap || packet.Timestamp-inLast > inClockRate
		if spurt {
			if started {
				// continue the camera clock with the real time since the last packet
				elapsed := uint64(t.Sub(lastTime) / time.Millisecond)
				outBase = outLast + uint32(elapsed*rate/1000)
			}
			inBase = packet.Timestamp
			started = true
		}

		out := outBase + uint32(uint64(packet.Timestamp-inBase)*rate/inClockRate)

		// rebase long spurts before the consumer timestamps difference can wrap
		if packet.Timestamp-inBase > 1<<30 {
			inBase, outBase = packet.Timestamp, out
		}

		clone := *packet
		clone.Marker = spurt
		clone.SequenceNumber = seq
		clone.Timestamp = out

		seq++
		inLast, outLast, lastTime = packet.Timestamp, out, t

		if n, err := session.WriteRTP(&clone); err == nil {
			c.Send += n
		}
	}
}

func (c *Client) Stop() error {
	if c.OnStop != nil {
		c.OnStop()
	}
	c.stopBackground() // before the connection closes: the keep-alive ends quietly
	c.txSession.Store(nil)
	if w := c.talk.Load(); w != nil {
		w.stop() // no talk report after the stop
	}

	if c.EndSession {
		c.endStream()
	}

	if c.videoSession != nil && c.videoSession.Remote != nil {
		c.srtp.DelSession(c.videoSession)
	}
	if c.audioSession != nil && c.audioSession.Remote != nil {
		c.srtp.DelSession(c.audioSession)
	}

	return c.Connection.Stop()
}

func (c *Client) trackByKind(kind string) *core.Receiver {
	for _, receiver := range c.Receivers {
		if receiver.Codec.Kind() == kind {
			return receiver
		}
	}
	return nil
}

func (c *Client) startMJPEG() error {
	receiver := c.Receivers[0]

	for {
		b, err := c.hap.GetImage(1920, 1080)
		if err != nil {
			return err
		}

		c.Recv += len(b)

		packet := &rtp.Packet{
			Header:  rtp.Header{Timestamp: core.Now90000()},
			Payload: b,
		}
		receiver.WriteRTP(packet)
	}
}

func (c *Client) srtpEndpoint() *srtp.Endpoint {
	return &srtp.Endpoint{
		Addr:       c.hap.LocalIP(),
		Port:       uint16(c.srtp.Port()),
		MasterKey:  []byte(core.RandString(16, 0)),
		MasterSalt: []byte(core.RandString(14, 0)),
		SSRC:       rand.Uint32(),
	}
}

func timekeeper(handler core.HandlerFunc) core.HandlerFunc {
	const sampleRate = 16000
	const sampleSize = 480

	var send time.Duration
	var firstTime time.Time

	return func(packet *rtp.Packet) {
		now := time.Now()

		if send != 0 {
			elapsed := now.Sub(firstTime) * sampleRate / time.Second
			if send+sampleSize > elapsed {
				return // drop overflow frame
			}
		} else {
			firstTime = now
		}

		send += sampleSize

		packet.Timestamp = uint32(send)

		handler(packet)
	}
}

const (
	// accepted burst of the camera audio before dropping packets
	timekeeperMaxAhead = 250 * time.Millisecond
	// gap in the camera audio after which timestamps jump to real time
	timekeeperMaxBehind = time.Second
	// longer sequence gaps are not counted as lost packets (reordering, restart)
	timekeeperMaxLost = 50
)

// audioTimekeeper picks the timekeeper of the camera audio: by packet duration for Opus
// and AAC-ELD with a known clock rate, the legacy one otherwise.
func audioTimekeeper(handler core.HandlerFunc, codec *core.Codec, now func() time.Time) core.HandlerFunc {
	if codec != nil && codec.ClockRate != 0 {
		switch codec.Name {
		case core.CodecOpus:
			return timekeeperOpus(handler, codec.ClockRate, now)
		case core.CodecELD:
			return timekeeperELD(handler, codec.ClockRate, now)
		}
	}
	return timekeeper(handler)
}

// timekeeperOpus rewrites the timestamps of the camera Opus audio and drops overflow packets.
// Unlike timekeeper (fixed 480 samples @ 16 kHz per packet), the duration of each packet
// comes from its TOC (RFC 6716), lost packets are counted and timestamps use the track clock rate.
func timekeeperOpus(handler core.HandlerFunc, clockRate uint32, now func() time.Time) core.HandlerFunc {
	return timekeeperFrames(handler, clockRate, opusDuration, audioRTPTime*time.Millisecond, now)
}

// eldFrameSamples: an AAC-ELD frame of a HomeKit camera, one per packet (as timekeeper assumes)
const eldFrameSamples = 480

// timekeeperELD rewrites the timestamps of the camera AAC-ELD audio like timekeeperOpus,
// one frame of 480 samples per packet. Unlike timekeeper, a pause of the camera audio
// (a camera that stops sending during silence, as the Aqara G4) moves the timestamps to
// real time: otherwise the audio falls further behind the video at each pause, until the
// players drop it.
func timekeeperELD(handler core.HandlerFunc, clockRate uint32, now func() time.Time) core.HandlerFunc {
	frame := time.Duration(eldFrameSamples) * time.Second / time.Duration(clockRate)
	return timekeeperFrames(handler, clockRate, func([]byte) time.Duration { return frame }, frame, now)
}

// timekeeperFrames rewrites the audio timestamps from the duration of each packet: lost
// packets (sequence gap) and pauses longer than timekeeperMaxBehind keep real time, a burst
// more than timekeeperMaxAhead ahead of real time is dropped. duration returns 0 for an
// invalid packet, which then counts as fallback.
func timekeeperFrames(handler core.HandlerFunc, clockRate uint32, duration func([]byte) time.Duration, fallback time.Duration, now func() time.Time) core.HandlerFunc {
	rate := uint64(clockRate)

	var start time.Time
	var send time.Duration // duration of the audio already sent
	var ts uint32
	var seq uint16

	return func(packet *rtp.Packet) {
		if len(packet.Payload) == 0 {
			return
		}

		dur := duration(packet.Payload)
		if dur == 0 {
			dur = fallback // invalid packet: requested packet time
		}

		t := now()

		lost := packet.SequenceNumber - seq - 1
		seq = packet.SequenceNumber

		if start.IsZero() {
			start = t
		} else {
			// lost packets: their time passes, as if they had been sent
			if lost > 0 && lost <= timekeeperMaxLost {
				send += time.Duration(lost) * dur
				ts += uint32(uint64(lost) * uint64(dur) * rate / uint64(time.Second))
			}

			elapsed := t.Sub(start)
			if send > elapsed+timekeeperMaxAhead {
				return // drop overflow packet
			}
			if gap := elapsed - send; gap > timekeeperMaxBehind {
				send += gap
				ts += uint32(uint64(gap/time.Millisecond) * rate / 1000)
			}
		}

		packet.Timestamp = ts

		send += dur
		ts += uint32(uint64(dur) * rate / uint64(time.Second))

		handler(packet)
	}
}

// opusDuration returns the audio duration of an Opus packet from its TOC (RFC 6716, 3.1),
// or zero for an invalid packet
func opusDuration(payload []byte) time.Duration {
	if len(payload) == 0 {
		return 0
	}

	header := opus.UnmarshalHeader(payload)

	frames := time.Duration(header.Frames)
	if header.Frames == 0xFF {
		// code 3: the number of frames is in the second byte (1..48)
		if len(payload) < 2 {
			return 0
		}
		if frames = time.Duration(payload[1] & 0b111111); frames == 0 || frames > 48 {
			return 0
		}
	}

	if dur := header.FrameSize * frames; dur <= 120*time.Millisecond {
		return dur
	}
	return 0
}
