package homekit

import (
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
)

// doorbellPing keeps an idle event stream alive, and lets a client detect a dead one.
var doorbellPing = 15 * time.Second

// doorbellQueue is the number of messages a slow API subscriber can lag behind.
const doorbellQueue = 16

// doorbells holds the doorbell subscription state of the cameras whose source
// has #doorbell=1, and delivers their presses.
var doorbells = newDoorbellHub()

// doorbellMsg is a subscription state, or a press.
type doorbellMsg struct {
	state   homekit.DoorbellState
	pressed bool
	press   homekit.DoorbellPress
	time    time.Time // when go2rtc received the press
}

type doorbellHub struct {
	mu     sync.Mutex
	states map[string]homekit.DoorbellState
	subs   map[string]map[chan doorbellMsg]struct{}
}

func newDoorbellHub() *doorbellHub {
	return &doorbellHub{
		states: map[string]homekit.DoorbellState{},
		subs:   map[string]map[chan doorbellMsg]struct{}{},
	}
}

func (h *doorbellHub) setState(id string, state homekit.DoorbellState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.states[id] = state
	h.send(id, doorbellMsg{state: state})
}

func (h *doorbellHub) press(id string, press homekit.DoorbellPress, t time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.send(id, doorbellMsg{state: homekit.DoorbellSubscribed, pressed: true, press: press, time: t})
}

// send delivers a message to every subscriber, in order. Unlike the motion, no
// message may be dropped silently: a subscriber whose queue is full is cut off,
// its channel closed, so that its event stream ends and its client knows it.
func (h *doorbellHub) send(id string, msg doorbellMsg) {
	for ch := range h.subs[id] {
		select {
		case ch <- msg:
		default:
			delete(h.subs[id], ch)
			close(ch)
		}
	}
}

// subscribe returns the channel of the messages (closed if the subscriber is
// cut off), the current state, and the function that ends the subscription.
func (h *doorbellHub) subscribe(id string) (<-chan doorbellMsg, homekit.DoorbellState, func()) {
	ch := make(chan doorbellMsg, doorbellQueue)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[id] == nil {
		h.subs[id] = map[chan doorbellMsg]struct{}{}
	}
	h.subs[id][ch] = struct{}{}
	return ch, h.states[id], func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs[id], ch) // a cut off subscriber is already gone: its channel is closed once
	}
}

func doorbellStateName(state homekit.DoorbellState) string {
	if state == homekit.DoorbellSubscribed {
		return "subscribed"
	}
	return "unknown"
}

func doorbellPressName(press homekit.DoorbellPress) string {
	switch press {
	case homekit.DoorbellSinglePress:
		return "single"
	case homekit.DoorbellDoublePress:
		return "double"
	case homekit.DoorbellLongPress:
		return "long"
	}
	return "unknown"
}

// doorbellEvent is the server-sent event of a message.
func doorbellEvent(msg doorbellMsg) string {
	if !msg.pressed {
		return "event: state\ndata: {\"state\":\"" + doorbellStateName(msg.state) + "\"}\n\n"
	}
	return "event: press\ndata: {\"press\":\"" + doorbellPressName(msg.press) +
		"\",\"value\":" + strconv.Itoa(int(msg.press)) +
		",\"time\":\"" + msg.time.UTC().Format("2006-01-02T15:04:05.000Z") + "\"}\n\n"
}

// apiHomekitDoorbell streams the doorbell of a HomeKit camera as server-sent
// events: the subscription state first ("event: state", subscribed or
// unknown), then every state change and every press ("event: press", with its
// kind and the time go2rtc received it), and a comment line as a keep-alive.
// GET /api/homekit/doorbell?src=<stream>.
func apiHomekitDoorbell(w http.ResponseWriter, r *http.Request) {
	stream := streams.Get(r.URL.Query().Get("src"))
	if stream == nil {
		http.Error(w, "stream not found", http.StatusNotFound)
		return
	}
	id := optionDeviceID(stream.Sources(), "doorbell")
	if id == "" {
		http.Error(w, "no homekit source with #doorbell=1", http.StatusNotFound)
		return
	}

	ch, state, cancel := doorbells.subscribe(id)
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

	if !write(doorbellEvent(doorbellMsg{state: state})) {
		return
	}

	ping := time.NewTicker(doorbellPing)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return // cut off: too slow, a press may be lost
			}
			if !write(doorbellEvent(msg)) {
				return
			}
		case <-ping.C:
			if !write(": ping\n\n") {
				return
			}
		}
	}
}
