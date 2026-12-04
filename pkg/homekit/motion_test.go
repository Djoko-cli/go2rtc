package homekit

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/stretchr/testify/require"
)

func motionAccessory() *hap.Accessory {
	return &hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "110", IID: 30, Characters: []*hap.Character{{Type: "120", IID: 31}}},
		{Type: "85", IID: 40, Characters: []*hap.Character{{Type: "22", IID: 41}, {Type: "75", IID: 42}}},
	}}
}

func TestMotionCharacteristicIsFoundByType(t *testing.T) {
	aid, iid, ok := motionCharacteristic(motionAccessory())
	require.True(t, ok)
	require.Equal(t, uint64(1), aid)
	require.Equal(t, uint64(41), iid)

	_, _, ok = motionCharacteristic(&hap.Accessory{AID: 1, Services: []*hap.Service{{Type: "85", IID: 40}}})
	require.False(t, ok, "motion sensor service without Motion Detected")

	_, _, ok = motionCharacteristic(&hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "86", IID: 40, Characters: []*hap.Character{{Type: "22", IID: 41}}},
	}})
	require.False(t, ok, "Motion Detected outside the Motion Sensor service")
}

// fakeCamera plays the camera side of a plain (already decrypted) HAP connection.
type fakeCamera struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
}

func (f *fakeCamera) request() (method, uri, body string) {
	f.t.Helper()
	_ = f.conn.SetReadDeadline(time.Now().Add(time.Second))
	req, err := http.ReadRequest(f.br)
	require.NoError(f.t, err)
	b, err := io.ReadAll(req.Body)
	require.NoError(f.t, err)
	return req.Method, req.URL.RequestURI(), string(b)
}

func (f *fakeCamera) send(status, body string) {
	_, _ = fmt.Fprintf(f.conn, "%s\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", status, len(body), body)
}

type motionReport struct {
	state MotionState
	err   error
}

func newMotionClient(t *testing.T) (*Client, *fakeCamera, chan motionReport) {
	cli, cam := net.Pipe()
	t.Cleanup(func() {
		_ = cli.Close()
		_ = cam.Close()
	})
	reports := make(chan motionReport, 16)
	c := &Client{
		hap:       &hap.Client{Conn: cli, DeviceAddress: "camera"},
		Motion:    true,
		motionAID: 1,
		motionIID: 41,
		OnMotion:  func(s MotionState, err error) { reports <- motionReport{s, err} },
	}
	return c, &fakeCamera{t: t, conn: cam, br: bufio.NewReader(cam)}, reports
}

func nextState(t *testing.T, reports chan motionReport) MotionState {
	t.Helper()
	select {
	case r := <-reports:
		require.NoError(t, r.err)
		return r.state
	case <-time.After(time.Second):
		t.Fatal("no motion state reported")
		return MotionUnknown
	}
}

func startMotionAsync(c *Client) chan error {
	errc := make(chan error, 1)
	go func() { errc <- c.startMotion() }()
	return errc
}

func waitErr(t *testing.T, errc chan error) error {
	t.Helper()
	select {
	case err := <-errc:
		return err
	case <-time.After(time.Second):
		t.Fatal("startMotion did not return")
		return nil
	}
}

// subscribe plays the camera side of a successful subscription, with the
// given current value.
func subscribe(t *testing.T, cam *fakeCamera, current string) {
	t.Helper()
	method, uri, body := cam.request()
	require.Equal(t, "PUT", method)
	require.Equal(t, "/characteristics", uri)
	require.JSONEq(t, `{"characteristics":[{"aid":1,"iid":41,"ev":true}]}`, body)
	cam.send("HTTP/1.1 204 No Content", "")

	method, uri, _ = cam.request()
	require.Equal(t, "GET", method)
	require.Equal(t, "/characteristics?id=1.41", uri)
	cam.send("HTTP/1.1 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":`+current+`}]}`)
}

func TestMotionSubscribesAndFollowsNotifications(t *testing.T) {
	c, cam, reports := newMotionClient(t)
	errc := startMotionAsync(c)

	subscribe(t, cam, "0")
	require.NoError(t, waitErr(t, errc))
	require.Equal(t, MotionClear, nextState(t, reports), "current value read after the subscription")

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`)
	require.Equal(t, MotionDetected, nextState(t, reports))

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":false}]}`)
	require.Equal(t, MotionClear, nextState(t, reports))

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":true}]}`)
	require.Equal(t, MotionDetected, nextState(t, reports))

	_ = cam.conn.Close()
	require.Equal(t, MotionUnknown, nextState(t, reports), "connection closed")
}

func TestMotionIgnoresOtherCharacteristicsAndValues(t *testing.T) {
	c, cam, reports := newMotionClient(t)
	errc := startMotionAsync(c)
	subscribe(t, cam, "1")
	require.NoError(t, waitErr(t, errc))
	require.Equal(t, MotionDetected, nextState(t, reports))

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":42,"value":0}]}`)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":2,"iid":41,"value":0}]}`)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":2}]}`)
	cam.send("EVENT/1.0 200 OK", `not json`)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":0}]}`)
	require.Equal(t, MotionClear, nextState(t, reports), "only the last notification is about Motion Detected with a valid value")
	select {
	case r := <-reports:
		t.Fatalf("a notification of another characteristic or value was reported: %v", r.state)
	case <-time.After(100 * time.Millisecond):
	}
}

// The initial read is skipped once a notification has been reported: a
// notification is as recent as the read, or newer, and the read must never
// override it (the motion episode would be lost).
func TestMotionInitialReadSkippedAfterNotification(t *testing.T) {
	c, cam, reports := newMotionClient(t)
	errc := startMotionAsync(c)

	_, _, _ = cam.request() // subscription
	cam.send("HTTP/1.1 204 No Content", "")
	_, _, _ = cam.request() // initial read
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`)
	cam.send("HTTP/1.1 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`)
	require.NoError(t, waitErr(t, errc))
	require.Equal(t, MotionDetected, nextState(t, reports))

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":0}]}`)
	require.Equal(t, MotionClear, nextState(t, reports), "next report: the next notification, not the initial read")
	select {
	case r := <-reports:
		t.Fatalf("unexpected report %v", r.state)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestMotionAcceptsMultiStatusSuccess(t *testing.T) {
	c, cam, reports := newMotionClient(t)
	errc := startMotionAsync(c)

	_, _, _ = cam.request()
	cam.send("HTTP/1.1 207 Multi-Status", `{"characteristics":[{"aid":1,"iid":41,"status":0}]}`)
	_, _, _ = cam.request()
	cam.send("HTTP/1.1 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":0}]}`)

	require.NoError(t, waitErr(t, errc))
	require.Equal(t, MotionClear, nextState(t, reports))
}

func TestMotionSubscriptionRefused(t *testing.T) {
	c, cam, reports := newMotionClient(t)
	errc := startMotionAsync(c)

	_, _, _ = cam.request()
	cam.send("HTTP/1.1 207 Multi-Status", `{"characteristics":[{"aid":1,"iid":41,"status":-70406}]}`)

	require.Error(t, waitErr(t, errc))
	select {
	case r := <-reports:
		t.Fatalf("no state expected after a refused subscription, got %v", r.state)
	default:
	}
}

func TestMotionWithoutSensorSendsNothing(t *testing.T) {
	c, _, _ := newMotionClient(t)
	c.motionIID = 0 // GetMedias found no Motion Detected characteristic

	require.Error(t, waitErr(t, startMotionAsync(c)))
}
