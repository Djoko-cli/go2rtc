package streams

import (
	"strings"
	"time"
)

// slowDial: a producer that takes longer to open is logged, with the time a reader waited
// for it (its lock included). Before, a failed or stuck dial was only traced: a stream that
// no longer answered its readers (g4_nvr on 17/12) left no line.
const slowDial = 10 * time.Second

// dialLine is the log line of a slow or failed dial, empty otherwise. The error text is not
// logged: exec copies the ffmpeg stderr into it, which repeats the input URL (trace keeps it).
func dialLine(url string, d time.Duration, err error) string {
	switch {
	case err != nil:
		return "[streams] dial failed after " + d.Round(time.Millisecond).String() + " url=" + safeURL(url)
	case d >= slowDial:
		return "[streams] slow dial: " + d.Round(time.Millisecond).String() + " url=" + safeURL(url)
	}
	return ""
}

// safeURL keeps what names the source and nothing else (a list of what is kept, not of what
// is removed): the scheme and the host of a URL, the program of an exec: or echo: source,
// the source of an ffmpeg: one. No user info, path, query, #options or arguments.
func safeURL(url string) string {
	i := strings.IndexByte(url, ':')
	if i <= 0 {
		return ""
	}
	scheme, rest := url[:i], url[i+1:]

	if strings.HasPrefix(rest, "//") {
		host := rest[2:]
		if j := strings.IndexAny(host, "?#"); j >= 0 {
			host = host[:j]
		}
		if at := strings.LastIndexByte(host, '@'); at >= 0 {
			host = host[at+1:] // a password may hold a slash: the user info ends at the last @
		}
		if j := strings.IndexByte(host, '/'); j >= 0 {
			host = host[:j]
		}
		return scheme + "://" + host
	}

	if j := strings.IndexAny(rest, " #?"); j >= 0 {
		rest = rest[:j]
	}
	if strings.Contains(rest, "://") {
		return scheme + ":" + safeURL(rest) // ffmpeg:rtsp://…
	}
	return scheme + ":" + rest
}
