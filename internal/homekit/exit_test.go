package homekit

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/stretchr/testify/require"
)

func TestLiveStreamsEndAtExit(t *testing.T) {
	var live liveStreams
	var a, b atomic.Int32
	ka, kb := new(int), new(int)

	live.add(ka, func() { a.Add(1) })
	live.add(kb, func() { b.Add(1) })
	live.remove(kb) // this producer stopped before the exit

	live.endAll()
	require.Equal(t, int32(1), a.Load())
	require.Zero(t, b.Load(), "a stopped producer is not ended again")
}

func TestLiveStreamsEndTogether(t *testing.T) {
	var live liveStreams
	for i := 0; i < 3; i++ {
		live.add(new(int), func() { time.Sleep(100 * time.Millisecond) })
	}
	start := time.Now()
	live.endAll()
	require.Less(t, time.Since(start), 250*time.Millisecond, "one camera after the other")
}

func TestEveryProducerIsLiveUntilItStops(t *testing.T) {
	client := &homekit.Client{}
	setOptions(client, testSource("02:00:00:00:00:26"), "") // no option: registered anyway

	live.mu.Lock()
	_, ok := live.end[client]
	live.mu.Unlock()
	require.True(t, ok, "a new producer ends its stream at the exit")

	require.NoError(t, client.Stop())
	live.mu.Lock()
	_, ok = live.end[client]
	live.mu.Unlock()
	require.False(t, ok, "a stopped producer is forgotten")
}
