package homekit

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
)

// motionPing keeps an idle event stream alive, and lets a client detect a dead one.
var motionPing = 15 * time.Second

// motions holds the motion state of the cameras whose source has #motion=1.
var motions = newMotionHub()

// motionHub keeps the last motion state of each camera, by device_id, and
// delivers every change to the API subscribers.
type motionHub struct {
	mu     sync.Mutex
	states map[string]homekit.MotionState
	subs   map[string]map[chan homekit.MotionState]struct{}
}

func newMotionHub() *motionHub {
	return &motionHub{
		states: map[string]homekit.MotionState{},
		subs:   map[string]map[chan homekit.MotionState]struct{}{},
	}
}

func (h *motionHub) set(id string, state homekit.MotionState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.states[id] = state
	for ch := range h.subs[id] {
		select { // a busy subscriber only gets the latest state
		case <-ch:
		default:
		}
		ch <- state
	}
}

// subscribe returns the channel of the changes, the current state, and the
// function that ends the subscription.
func (h *motionHub) subscribe(id string) (<-chan homekit.MotionState, homekit.MotionState, func()) {
	ch := make(chan homekit.MotionState, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[id] == nil {
		h.subs[id] = map[chan homekit.MotionState]struct{}{}
	}
	h.subs[id][ch] = struct{}{}
	return ch, h.states[id], func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs[id], ch)
	}
}

// motionDeviceID returns the device_id of the HomeKit source with the motion
// option (#motion=1) among the sources of a stream.
func motionDeviceID(sources []string) string {
	return optionDeviceID(sources, "motion")
}

// optionDeviceID returns the device_id of the HomeKit source with the given
// option set to 1 (#motion=1, #doorbell=1) among the sources of a stream.
func optionDeviceID(sources []string, option string) string {
	for _, source := range sources {
		if !strings.HasPrefix(source, "homekit://") {
			continue
		}
		rawURL, rawQuery, _ := strings.Cut(source, "#")
		if streams.ParseQuery(rawQuery).Get(option) != "1" {
			continue
		}
		if id := deviceID(rawURL); id != "" {
			return id
		}
	}
	return ""
}

// deviceID reads the device_id parameter of a HomeKit URL. The error is
// dropped on purpose: the URL holds the pairing keys, and an error message
// would copy it.
func deviceID(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Query().Get("device_id")
}

// motionValue is the JSON value of a state: true, false, or null when unknown.
func motionValue(state homekit.MotionState) string {
	switch state {
	case homekit.MotionDetected:
		return "true"
	case homekit.MotionClear:
		return "false"
	}
	return "null"
}

// apiHomekitMotion streams the motion state of a HomeKit camera as
// server-sent events: the current state first, then every change, and a
// comment line as a keep-alive. GET /api/homekit/motion?src=<stream>.
func apiHomekitMotion(w http.ResponseWriter, r *http.Request) {
	stream := streams.Get(r.URL.Query().Get("src"))
	if stream == nil {
		http.Error(w, "stream not found", http.StatusNotFound)
		return
	}
	id := motionDeviceID(stream.Sources())
	if id == "" {
		http.Error(w, "no homekit source with #motion=1", http.StatusNotFound)
		return
	}

	ch, state, cancel := motions.subscribe(id)
	defer cancel()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	rc := http.NewResponseController(w)
	write := func(s string) bool {
		if _, err := io.WriteString(w, s); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	event := func(state homekit.MotionState) string {
		return "event: motion\ndata: {\"motion\":" + motionValue(state) + "}\n\n"
	}

	if !write(event(state)) {
		return
	}

	ping := time.NewTicker(motionPing)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case state = <-ch:
			if !write(event(state)) {
				return
			}
		case <-ping.C:
			if !write(": ping\n\n") {
				return
			}
		}
	}
}
