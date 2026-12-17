package homekit

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAudioWatchSilentAfterLimit(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	w := newAudioWatch(5*time.Minute, t0)

	require.False(t, w.silent(t0.Add(time.Second), 3, 1), "audio seen: armed")
	require.False(t, w.silent(t0.Add(5*time.Minute), 3, 1), "4 min 59 s since the last change")
	require.True(t, w.silent(t0.Add(5*time.Minute+time.Second), 3, 1))
}

func TestAudioWatchPacketsOrReportsKeepItAlive(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	w := newAudioWatch(5*time.Minute, t0)

	require.False(t, w.silent(t0.Add(4*time.Minute), 100, 3))
	require.False(t, w.silent(t0.Add(8*time.Minute), 100, 3), "4 min since the last change")
	require.True(t, w.silent(t0.Add(9*time.Minute), 100, 3), "5 min since the last change")

	w = newAudioWatch(5*time.Minute, t0)
	require.False(t, w.silent(t0.Add(4*time.Minute), 0, 1), "sender reports alone: the camera audio is alive")
	require.False(t, w.silent(t0.Add(8*time.Minute), 0, 1))
	require.False(t, w.silent(t0.Add(8*time.Minute+time.Second), 0, 2), "a new sender report")
	require.False(t, w.silent(t0.Add(13*time.Minute), 0, 2))
	require.True(t, w.silent(t0.Add(13*time.Minute+time.Second), 0, 2))

	w = newAudioWatch(5*time.Minute, t0)
	require.False(t, w.silent(t0.Add(4*time.Minute), 7, 0), "packets alone")
	require.False(t, w.silent(t0.Add(8*time.Minute), 9, 0), "new packets, no sender report")
	require.False(t, w.silent(t0.Add(12*time.Minute), 9, 0))
	require.True(t, w.silent(t0.Add(13*time.Minute), 9, 0))
}

func TestAudioWatchPeriod(t *testing.T) {
	require.Equal(t, 30*time.Second, audioWatchPeriod(5*time.Minute))
	require.Equal(t, time.Second, audioWatchPeriod(5*time.Second), "at least one second")
}

// a camera without audio (muted) never arms the watch: no restart loop
func TestAudioWatchNeedsAudioOnce(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	w := newAudioWatch(5*time.Minute, t0)
	require.False(t, w.silent(t0.Add(5*time.Minute), 0, 0))
	require.False(t, w.silent(t0.Add(time.Hour), 0, 0), "no audio since the start: not armed")

	require.False(t, w.silent(t0.Add(time.Hour+time.Second), 0, 1), "the first sender report arms it")
	require.True(t, w.silent(t0.Add(time.Hour+5*time.Minute+time.Second), 0, 1))
}
