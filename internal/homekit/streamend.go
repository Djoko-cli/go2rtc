package homekit

import (
	"fmt"
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
)

// streamEndLine describes the end of a HomeKit stream in one log line.
func streamEndLine(id string, end homekit.StreamEnd) string {
	var b strings.Builder
	reason := "ended: stopped"
	switch {
	case end.Running:
		reason = "running"
	case end.AudioSilent > 0:
		reason = "ended: no camera audio for " + end.AudioSilent.String() + ", restarting"
	case !end.Stopped:
		reason = "ended: no packet for " + end.Timeout.String()
	}
	fmt.Fprintf(&b, "[homekit] stream %s %s, after %s, service %d (%s), video=%d audio=%d",
		id, reason, round(end.Length), end.Service, end.Statuses, end.Video, end.Audio)
	if end.FirstVideo < 0 {
		b.WriteString(", no video packet")
	} else {
		fmt.Fprintf(&b, ", first video after %s, last video %s before the end", round(end.FirstVideo), round(end.LastVideo))
	}
	fmt.Fprintf(&b, ", rtcp=%d, rejected rtp=%d", end.RTCP, end.Rejected)
	fmt.Fprintf(&b, ", camera sender reports: video %d (sent %d), audio %d (sent %d)",
		end.VideoReports, end.VideoSent, end.AudioReports, end.AudioSent)
	fmt.Fprintf(&b, ", srtp server drops: unknown ssrc=%d", end.Drops.UnknownSSRC)
	if end.Drops.UnknownSSRC > 0 {
		fmt.Fprintf(&b, " (last %08x)", end.Drops.LastUnknownSSRC)
	}
	fmt.Fprintf(&b, ", other type=%d", end.Drops.OtherType)
	if end.Drops.OtherType > 0 {
		fmt.Fprintf(&b, " (last %d)", end.Drops.LastOtherType)
	}
	for i, u := range end.Unknown {
		if i == 0 {
			b.WriteString(", unknown ssrc seen: ")
		} else {
			b.WriteString("; ")
		}
		b.WriteString(unknownText(u))
	}
	return b.String()
}

// unknownText: "aa6ca055 rtp pt 110 x13000 from <addr> (first 18:20:01Z, last 18:56:00Z)", times in UTC.
func unknownText(u srtp.UnknownSSRC) string {
	kind := fmt.Sprintf("rtp pt %d x%d", u.PayloadType&0x7f, u.RTP)
	if u.RTP == 0 {
		kind = fmt.Sprintf("rtcp type %d x%d", u.PayloadType, u.RTCP)
	} else if u.RTCP > 0 {
		kind += fmt.Sprintf(" rtcp x%d", u.RTCP)
	}
	return fmt.Sprintf("%08x %s from %s (first %s, last %s)", u.SSRC, kind, u.From,
		u.First.UTC().Format("15:04:05Z"), u.Last.UTC().Format("15:04:05Z"))
}

// setStats reads #stats=<seconds>: a line of counters while the stream runs.
func setStats(client *homekit.Client, id, s string) {
	if s == "" {
		return
	}
	n, err := parseSeconds(s)
	if err != nil || n < time.Minute || n > time.Hour {
		log.Warn().Msgf("[homekit] stats outside %s..%s: off", time.Minute, time.Hour)
		return
	}
	client.StatsEvery = n
	client.OnStats = func(stats homekit.StreamEnd) {
		log.Info().Msg(streamEndLine(id, stats))
	}
}

func round(d time.Duration) time.Duration {
	return d.Round(time.Millisecond)
}

// streamStartLine: the stream the camera agreed to send, and whether its audio has a reader
func streamStartLine(id string, start homekit.StreamStart) string {
	audio := "none"
	if start.Audio != nil {
		audio = fmt.Sprintf("%s/%d", start.Audio.Name, start.Audio.ClockRate)
	}
	reader := "no"
	if start.AudioReader {
		reader = "yes"
	}
	return fmt.Sprintf("[homekit] stream %s started: service %d (%s), video %dx%d, audio %s, audio reader: %s",
		id, start.Service, start.Statuses, start.Width, start.Height, audio, reader)
}

// backchannelLine: a two-way audio track attached, or a talk ended, with what the camera received
func backchannelLine(id string, report homekit.BackchannelReport) string {
	codec := "?"
	if report.Codec != nil {
		codec = fmt.Sprintf("%s/%d", report.Codec.Name, report.Codec.ClockRate)
	}
	if report.Attached {
		return fmt.Sprintf("[homekit] stream %s: backchannel %s attached", id, codec)
	}
	return fmt.Sprintf("[homekit] stream %s: backchannel %s talk ended: sent %d packets (session %d), camera receiver reports %d (highest seq %d, lost %d)",
		id, codec, report.Sent, report.SessionSent, report.CameraReports, report.HighestSeq, report.Lost)
}

// audioReaderLine: an audio reader joined a running stream (opened by a video reader alone)
func audioReaderLine(id string, codec *core.Codec) string {
	return fmt.Sprintf("[homekit] stream %s: audio reader joined, %s/%d", id, codec.Name, codec.ClockRate)
}

// setAudioWatch reads #audiowatch=<seconds>: a stream whose camera audio has not moved for
// this long ends, and a new one starts. Outside 1 min..1 h, off.
func setAudioWatch(client *homekit.Client, s string) {
	if s == "" {
		return
	}
	n, err := parseSeconds(s)
	if err != nil || n < time.Minute || n > time.Hour {
		log.Warn().Msgf("[homekit] audiowatch outside %s..%s: off", time.Minute, time.Hour)
		return
	}
	client.AudioWatch = n
}

// setTimeout reads #timeout=<seconds>: the wait for a packet before the stream ends.
// Without it, or outside TimeoutMin..TimeoutMax, the default wait (core.ConnDeadline).
func setTimeout(client *homekit.Client, s string) {
	if s == "" {
		return
	}
	n, err := parseSeconds(s)
	if err != nil || n < homekit.TimeoutMin || n > homekit.TimeoutMax {
		log.Warn().Msgf("[homekit] timeout outside %s..%s: default", homekit.TimeoutMin, homekit.TimeoutMax)
		return
	}
	client.Timeout = n
}

// parseSeconds reads a whole number of seconds, compared before the conversion: a huge
// value must not wrap.
func parseSeconds(s string) (time.Duration, error) {
	var n int64
	if _, err := fmt.Sscan(s, &n); err != nil || fmt.Sprint(n) != s {
		return 0, fmt.Errorf("not a number of seconds")
	}
	if n < 0 || n > int64(time.Hour/time.Second) {
		return time.Hour + time.Second, nil
	}
	return time.Duration(n) * time.Second, nil
}
