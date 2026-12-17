package streams

import (
	"strings"
	"time"
)

// slowDial: a producer that takes longer to open is logged, with the time a reader waited
// for it (its lock included). Before, a failed or stuck dial was only traced: a stream that
// no longer answered its readers (g4_nvr on 17/12) left no line.
const slowDial = 10 * time.Second

// dialLine is the log line of a slow or failed dial, empty otherwise
func dialLine(url string, d time.Duration, err error) string {
	switch {
	case err != nil:
		return "[streams] dial failed after " + d.Round(time.Millisecond).String() + ": " + err.Error() + " url=" + safeURL(url)
	case d >= slowDial:
		return "[streams] slow dial: " + d.Round(time.Millisecond).String() + " url=" + safeURL(url)
	}
	return ""
}

// safeURL keeps the scheme, the host and the path: no user info, no query
// (a homekit:// source carries its keys in the query)
func safeURL(url string) string {
	if i := strings.IndexByte(url, '?'); i >= 0 {
		url = url[:i]
	}
	if i := strings.Index(url, "://"); i >= 0 {
		if at := strings.LastIndexByte(url[i+3:], '@'); at >= 0 {
			url = url[:i+3] + url[i+3+at+1:]
		}
	}
	return url
}
