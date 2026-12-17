package homekit

import "sync"

// liveStreams: the HomeKit producers alive, each with the end command of its stream. When
// go2rtc exits (docker restart), each camera is asked to end its stream session: otherwise
// it keeps streaming to the old session and, once its RTCP timeout passes, it closes the
// HAP connection of the new go2rtc too (the Aqara G4, about 60 s after each restart).
type liveStreams struct {
	mu  sync.Mutex
	end map[any]func()
}

var live liveStreams

func (l *liveStreams) add(key any, end func()) {
	l.mu.Lock()
	if l.end == nil {
		l.end = map[any]func(){}
	}
	l.end[key] = end
	l.mu.Unlock()
}

func (l *liveStreams) remove(key any) {
	l.mu.Lock()
	delete(l.end, key)
	l.mu.Unlock()
}

// endAll ends every live stream at once, and returns when all are done; each end command
// is bounded by the producer
func (l *liveStreams) endAll() {
	l.mu.Lock()
	var ends []func()
	for _, end := range l.end {
		ends = append(ends, end)
	}
	l.mu.Unlock()

	var wg sync.WaitGroup
	for _, end := range ends {
		wg.Add(1)
		go func(end func()) {
			defer wg.Done()
			end()
		}(end)
	}
	wg.Wait()
}
