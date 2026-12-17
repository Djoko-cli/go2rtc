package shell

import (
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExitHooksRunTogetherWithinTheWait(t *testing.T) {
	var h exitHooks
	var ran atomic.Int32
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	h.add(func() { <-release }) // a hook that never ends
	h.add(func() { ran.Add(1) })
	h.add(func() { time.Sleep(20 * time.Millisecond); ran.Add(1) })

	start := time.Now()
	h.run(200 * time.Millisecond)
	require.Less(t, time.Since(start), time.Second, "a stuck hook held the exit")
	require.Equal(t, int32(2), ran.Load(), "the other hooks ran")
}

func TestExitHooksReturnWhenAllDone(t *testing.T) {
	var h exitHooks
	h.add(func() {})
	start := time.Now()
	h.run(time.Hour)
	require.Less(t, time.Since(start), time.Second)

	var empty exitHooks
	empty.run(time.Hour) // nothing to wait for
}

func TestRunUntilSignalRunsTheExitHooks(t *testing.T) {
	saved := onExit
	t.Cleanup(func() { onExit = saved })
	onExit = exitHooks{}

	var ran atomic.Bool
	OnExit(func() { ran.Store(true) })

	sigs := make(chan os.Signal, 1)
	sigs <- syscall.SIGTERM
	runUntil(sigs)
	require.True(t, ran.Load(), "the hooks run before the process ends")
}
