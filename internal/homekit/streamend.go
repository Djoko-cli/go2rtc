package homekit

import (
	"fmt"
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/homekit"
)

// streamEndLine describes the end of a HomeKit stream in one log line.
func streamEndLine(id string, end homekit.StreamEnd) string {
	var b strings.Builder
	reason := "stopped"
	if !end.Stopped {
		reason = "no packet for " + end.Timeout.String()
	}
	fmt.Fprintf(&b, "[homekit] stream %s ended: %s, after %s, service %d (%s), video=%d audio=%d",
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
	return b.String()
}

func round(d time.Duration) time.Duration {
	return d.Round(time.Millisecond)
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
	if n < 0 || n > int64(homekit.TimeoutMax/time.Second) {
		return homekit.TimeoutMax + time.Second, nil
	}
	return time.Duration(n) * time.Second, nil
}
