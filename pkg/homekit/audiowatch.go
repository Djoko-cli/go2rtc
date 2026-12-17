package homekit

import "time"

// audioWatch tells a stream whose camera audio stopped for good: no audio packet and no audio
// sender report for limit. A camera that pauses its audio during silence keeps sending its
// sender reports; a camera that dropped its audio stream (the Aqara G4 after its link degraded)
// sends neither, until a new stream is set up.
type audioWatch struct {
	limit            time.Duration
	last             time.Time // last change of a counter, or the stream start
	packets, reports int64
}

func newAudioWatch(limit time.Duration, start time.Time) *audioWatch {
	return &audioWatch{limit: limit, last: start}
}

// silent reads the counters now: true once they have not moved for the limit, after the
// camera audio was seen at least once (a camera without audio would restart in a loop)
func (w *audioWatch) silent(now time.Time, packets, reports int64) bool {
	if packets != w.packets || reports != w.reports {
		w.packets, w.reports, w.last = packets, reports, now
		return false
	}
	if w.packets == 0 && w.reports == 0 {
		return false // no camera audio yet in this stream
	}
	return now.Sub(w.last) >= w.limit
}

// audioWatchPeriod: the counters are read ten times per limit, at least every second
func audioWatchPeriod(limit time.Duration) time.Duration {
	if period := limit / 10; period > time.Second {
		return period
	}
	return time.Second
}
