package shell

import (
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

func QuoteSplit(s string) []string {
	var a []string

	for len(s) > 0 {
		switch c := s[0]; c {
		case '\t', '\n', '\r', ' ': // unicode.IsSpace
			s = s[1:]
		case '"', '\'': // quote chars
			if i := strings.IndexByte(s[1:], c); i > 0 {
				a = append(a, s[1:i+1])
				s = s[i+2:]
			} else {
				return nil // error
			}
		default:
			i := strings.IndexAny(s, "\t\n\r ")
			if i > 0 {
				a = append(a, s[:i])
				s = s[i:]
			} else {
				a = append(a, s)
				s = ""
			}
		}
	}

	return a
}

func RunUntilSignal() {
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	runUntil(sigs)
}

// runUntil waits for the exit signal, then runs the exit hooks
func runUntil(sigs <-chan os.Signal) {
	println("exit with signal:", (<-sigs).String())
	onExit.run(exitWait)
}

type exitHooks struct {
	mu  sync.Mutex
	fns []func()
}

func (h *exitHooks) add(f func()) {
	h.mu.Lock()
	h.fns = append(h.fns, f)
	h.mu.Unlock()
}

// run starts every hook at once and returns when all are done, or after wait
func (h *exitHooks) run(wait time.Duration) {
	h.mu.Lock()
	fns := h.fns
	h.mu.Unlock()

	var wg sync.WaitGroup
	for _, f := range fns {
		wg.Add(1)
		go func(f func()) {
			defer wg.Done()
			f()
		}(f)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(wait):
	}
}

var onExit exitHooks

// exitWait bounds the hooks: the process ends even if one of them hangs
const exitWait = 3 * time.Second

// OnExit adds a hook that runs after the exit signal, before the process ends,
// at the same time as the other hooks and for exitWait at most (a camera stream to end).
func OnExit(f func()) {
	onExit.add(f)
}
