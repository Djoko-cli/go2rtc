package streams

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDialLine(t *testing.T) {
	require.Empty(t, dialLine("ffmpeg:g4#audio=aac", 2*time.Second, nil), "a quick dial says nothing")

	line := dialLine("ffmpeg:g4#audio=aac", 12*time.Second, nil)
	require.Equal(t, "[streams] slow dial: 12s url=ffmpeg:g4#audio=aac", line)

	line = dialLine("ffmpeg:g4#audio=aac", 30*time.Second, errors.New("exec: timeout"))
	require.Equal(t, "[streams] dial failed after 30s: exec: timeout url=ffmpeg:g4#audio=aac", line)

	line = dialLine("rtsp://user:secret@cam/x", 0, errors.New("refused"))
	require.NotContains(t, line, "secret", "no password in the log")
}

func TestSafeURL(t *testing.T) {
	require.Equal(t, "homekit://192.0.2.1:51826", safeURL("homekit://192.0.2.1:51826?client_id=X&client_private=SECRET"))
	require.Equal(t, "rtsp://cam/x", safeURL("rtsp://user:secret@cam/x"))
	require.Equal(t, "ffmpeg:g4#audio=aac#input=rtsp_g4a", safeURL("ffmpeg:g4#audio=aac#input=rtsp_g4a"))
}
