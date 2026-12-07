package homekit

import (
	"net"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/stretchr/testify/require"
)

func TestKeepAliveCharacteristicIsTheAccessoryName(t *testing.T) {
	acc := &hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "85", IID: 40, Characters: []*hap.Character{{Type: "23", IID: 44}}},
		{Type: "3E", IID: 1, Characters: []*hap.Character{{Type: "14", IID: 2}, {Type: "23", IID: 3}}},
	}}
	aid, iid, ok := keepAliveCharacteristic(acc)
	require.True(t, ok)
	require.Equal(t, uint64(1), aid)
	require.Equal(t, uint64(3), iid)

	_, _, ok = keepAliveCharacteristic(&hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "85", IID: 40, Characters: []*hap.Character{{Type: "23", IID: 44}}},
	}})
	require.False(t, ok, "Name outside Accessory Information")
}

func newKeepAliveClient(t *testing.T, motion bool) (*Client, *fakeCamera, chan motionReport, chan error, chan struct{}) {
	c, cam, reports := newMotionClient(t)
	c.Motion = motion
	c.KeepAlive = 20 * time.Millisecond
	c.aliveAID, c.aliveIID = 1, 3
	errs := make(chan error, 4)
	oks := make(chan struct{}, 16)
	c.OnKeepAlive = func(err error) {
		if err != nil {
			errs <- err
		} else {
			oks <- struct{}{}
		}
	}
	return c, cam, reports, errs, oks
}

// answerKeepAlive plays the camera side of one keep-alive read.
func answerKeepAlive(t *testing.T, cam *fakeCamera) {
	t.Helper()
	method, uri, _ := cam.request()
	require.Equal(t, "GET", method)
	require.Equal(t, "/characteristics?id=1.3", uri)
	cam.send("HTTP/1.1 200 OK", `{"characteristics":[{"aid":1,"iid":3,"value":"Camera"}]}`)
}

func runBackground(c *Client) chan struct{} {
	done := make(chan struct{})
	go func() {
		c.background()
		close(done)
	}()
	return done
}

func waitDone(t *testing.T, done chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal(what)
	}
}

func TestKeepAliveReadsUntilStopped(t *testing.T) {
	c, cam, reports, errs, oks := newKeepAliveClient(t, false)
	done := runBackground(c)

	for i := 0; i < 3; i++ {
		answerKeepAlive(t, cam)
	}
	method, _, _ := cam.request() // a read in flight, never answered
	require.Equal(t, "GET", method)

	// a stop closes the connection: the read in flight fails, quietly
	c.stopBackground()
	_ = cam.conn.Close()
	waitDone(t, done, "the keep-alive did not stop")

	require.Empty(t, errs, "a normal stop is not an error")
	require.Empty(t, reports, "no motion without the motion option")
	require.Len(t, oks, 3, "each successful read is reported")
}

func TestKeepAliveReportsADeadConnection(t *testing.T) {
	c, cam, _, errs, _ := newKeepAliveClient(t, false)
	done := runBackground(c)

	answerKeepAlive(t, cam)
	_ = cam.conn.Close() // the camera drops the connection

	waitDone(t, done, "the keep-alive did not end with the connection")
	select {
	case err := <-errs:
		require.Error(t, err)
	default:
		t.Fatal("the dead connection was not reported")
	}
}

func TestKeepAliveFollowsTheMotionSubscription(t *testing.T) {
	c, cam, reports, errs, _ := newKeepAliveClient(t, true)
	done := runBackground(c)

	subscribe(t, cam, "0")
	require.Equal(t, MotionClear, nextState(t, reports))

	// a notification before the keep-alive read, another one between the
	// read and its answer: each goes to OnMotion, the answer to the read
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`)
	require.Equal(t, MotionDetected, nextState(t, reports))

	method, uri, _ := cam.request()
	require.Equal(t, "GET", method)
	require.Equal(t, "/characteristics?id=1.3", uri)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":0}]}`)
	cam.send("HTTP/1.1 200 OK", `{"characteristics":[{"aid":1,"iid":3,"value":"Camera"}]}`)
	require.Equal(t, MotionClear, nextState(t, reports))

	answerKeepAlive(t, cam)

	c.stopBackground()
	_ = cam.conn.Close()
	waitDone(t, done, "the keep-alive did not stop")
	require.Equal(t, MotionUnknown, nextState(t, reports), "the closed connection is still reported")
	require.Empty(t, errs)
}

func TestKeepAliveAfterARefusedSubscription(t *testing.T) {
	c, cam, reports, errs, _ := newKeepAliveClient(t, true)
	done := runBackground(c)

	method, _, _ := cam.request()
	require.Equal(t, "PUT", method)
	cam.send("HTTP/1.1 207 Multi-Status", `{"characteristics":[{"aid":1,"iid":41,"status":-70404}]}`)
	r := <-reports
	require.Equal(t, MotionUnknown, r.state)
	require.Error(t, r.err)

	// the connection is alive: it is still kept alive
	answerKeepAlive(t, cam)

	c.stopBackground()
	_ = cam.conn.Close()
	waitDone(t, done, "the keep-alive did not stop")
	require.Empty(t, errs)
}

func TestKeepAliveNeedsItsCharacteristic(t *testing.T) {
	c, cam, _, _, _ := newKeepAliveClient(t, false)
	c.aliveIID = 0
	done := runBackground(c)
	waitDone(t, done, "background waited without a characteristic to read")

	_ = cam.conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	_, err := cam.br.ReadByte()
	var ne net.Error
	require.ErrorAs(t, err, &ne)
	require.True(t, ne.Timeout(), "no request may be sent")
}

func TestKeepAliveOff(t *testing.T) {
	c, cam, _, _, _ := newKeepAliveClient(t, false)
	c.KeepAlive = 0
	done := runBackground(c)
	waitDone(t, done, "background waited with the keep-alive off")

	_ = cam.conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	_, err := cam.br.ReadByte()
	var ne net.Error
	require.ErrorAs(t, err, &ne)
	require.True(t, ne.Timeout(), "no request may be sent")
}

func TestStopEndsTheBackground(t *testing.T) {
	c := &Client{}
	require.NoError(t, c.Stop())
	select {
	case <-c.done():
	default:
		t.Fatal("Stop did not signal the background work")
	}
	require.NoError(t, c.Stop(), "a second stop is harmless")
}

func TestKeepAliveStopsWithoutWaitingForTheNextRead(t *testing.T) {
	c, _, _, errs, _ := newKeepAliveClient(t, false)
	c.KeepAlive = time.Hour
	done := runBackground(c)
	c.stopBackground() // the connection stays open
	waitDone(t, done, "the keep-alive waited for its next read")
	require.Empty(t, errs)
}

func TestGetMediasFindsTheKeepAliveCharacteristic(t *testing.T) {
	c, cam, _ := newMotionClient(t)
	c.Motion = false
	c.KeepAlive = 10 * time.Second
	go func() {
		method, uri, _ := cam.request()
		if method == "GET" && uri == "/accessories" {
			cam.send("HTTP/1.1 200 OK", `{"accessories":[{"aid":1,"services":[{"type":"3E","iid":1,"characteristics":[{"type":"23","iid":3,"perms":["pr"],"format":"string","value":"Camera"}]}]}]}`)
		}
	}()
	require.Nil(t, c.GetMedias(), "no stream configuration in this accessory")
	require.Equal(t, uint64(1), c.aliveAID)
	require.Equal(t, uint64(3), c.aliveIID)
}

// refuseKeepAlive plays the camera side of a keep-alive read answered with an error.
func refuseKeepAlive(t *testing.T, cam *fakeCamera) {
	t.Helper()
	method, uri, _ := cam.request()
	require.Equal(t, "GET", method)
	require.Equal(t, "/characteristics?id=1.3", uri)
	cam.send("HTTP/1.1 503 Service Unavailable", `{"status":-70402}`)
}

func TestKeepAliveSurvivesAnErrorAnswer(t *testing.T) {
	for _, motion := range []bool{false, true} {
		c, cam, _, errs, _ := newKeepAliveClient(t, motion)
		done := runBackground(c)
		if motion {
			subscribe(t, cam, "0")
		}

		answerKeepAlive(t, cam)
		refuseKeepAlive(t, cam) // its body must not spoil the next answer
		answerKeepAlive(t, cam)
		refuseKeepAlive(t, cam)
		refuseKeepAlive(t, cam)
		answerKeepAlive(t, cam) // a success resets the count of failures
		refuseKeepAlive(t, cam)
		answerKeepAlive(t, cam)

		c.stopBackground()
		_ = cam.conn.Close()
		waitDone(t, done, "the keep-alive did not stop")
		require.Len(t, errs, 4, "each error answer is reported, none ends the keep-alive")
	}
}

func TestKeepAliveGivesUpAfterThreeErrorAnswers(t *testing.T) {
	c, cam, _, errs, _ := newKeepAliveClient(t, false)
	done := runBackground(c)

	refuseKeepAlive(t, cam)
	refuseKeepAlive(t, cam)
	refuseKeepAlive(t, cam)

	waitDone(t, done, "the keep-alive did not give up")
	require.Len(t, errs, 3)
}

// closeProbe is a transport that records whether the background work was
// already told to stop when the connection closes.
type closeProbe struct {
	c          *Client
	stopped    bool
	closeCalls int
}

func (p *closeProbe) Close() error {
	p.closeCalls++
	select {
	case <-p.c.done():
		p.stopped = true
	default:
	}
	return nil
}

func TestStopSignalsBeforeClosingTheConnection(t *testing.T) {
	c := &Client{}
	probe := &closeProbe{c: c}
	c.Transport = probe
	require.NoError(t, c.Stop())
	require.Equal(t, 1, probe.closeCalls)
	require.True(t, probe.stopped, "the keep-alive must know before its read fails")
}
