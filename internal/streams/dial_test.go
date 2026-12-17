package streams

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDialLine(t *testing.T) {
	require.Empty(t, dialLine("ffmpeg:g4#audio=aac", 2*time.Second, nil), "a quick dial says nothing")

	line := dialLine("ffmpeg:g4#audio=aac", 12*time.Second, nil)
	require.Equal(t, "[streams] slow dial: 12s url=ffmpeg:g4", line)

	// the error text is not logged: exec copies the ffmpeg stderr, which repeats its input URL
	line = dialLine("ffmpeg:g4#audio=aac", 30*time.Second, errors.New("exec/rtsp\nrtsp://user:SECRET-7f3a@cam/x: refused"))
	require.Equal(t, "[streams] dial failed after 30s url=ffmpeg:g4", line)
}

// every form of source of the repository: only the scheme, the host and the program are kept
func TestSafeURL(t *testing.T) {
	for raw, want := range map[string]string{
		"homekit://192.0.2.1:51826?client_id=X&client_private=SECRET-7f3a": "homekit://192.0.2.1:51826",
		"rtsp://user:SECRET-7f3a@cam:554/path/SECRET-7f3a?x=1":             "rtsp://cam:554",
		"rtsp://cam/x#header=Authorization: Bearer SECRET-7f3a":            "rtsp://cam",
		"rtsp://user:SECRET@7f3a@cam/x":                                    "rtsp://cam",
		"rtsp://user:SECRET/7f3a@cam/x":                                    "rtsp://cam",
		"rtsp://127.0.0.1:8554/g4?video#timeout=30":                        "rtsp://127.0.0.1:8554",
		"ffmpeg:g4#audio=aac#input=rtsp_g4a#raw=-af aresample=async=1":     "ffmpeg:g4",
		"ffmpeg:rtsp://user:SECRET-7f3a@cam/x#video=copy":                  "ffmpeg:rtsp://cam",
		"exec:ffmpeg -u user:SECRET-7f3a -i rtsp://cam/x -f rtsp {output}": "exec:ffmpeg",
		"echo:/bin/echo SECRET-7f3a":                                       "echo:/bin/echo",
		"SECRET-7f3a":                                                      "",
	} {
		got := safeURL(raw)
		require.Equal(t, want, got, raw)
		require.False(t, strings.Contains(got, "SECRET") || strings.Contains(got, "7f3a"), "a secret is logged")
	}
}
