package homekit

import (
	"bufio"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/stretchr/testify/require"
)

func TestDoorbellCharacteristicIsFoundByType(t *testing.T) {
	acc := &hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "85", IID: 40, Characters: []*hap.Character{{Type: "22", IID: 41}}},
		{Type: "121", IID: 50, Characters: []*hap.Character{{Type: "23", IID: 52}, {Type: "73", IID: 51}}},
	}}
	aid, iid, ok := doorbellCharacteristic(acc)
	require.True(t, ok)
	require.Equal(t, uint64(1), aid)
	require.Equal(t, uint64(51), iid)

	_, _, ok = doorbellCharacteristic(&hap.Accessory{AID: 1, Services: []*hap.Service{{Type: "121", IID: 50}}})
	require.False(t, ok, "doorbell service without Programmable Switch Event")

	_, _, ok = doorbellCharacteristic(&hap.Accessory{AID: 1, Services: []*hap.Service{
		{Type: "89", IID: 50, Characters: []*hap.Character{{Type: "73", IID: 51}}},
	}})
	require.False(t, ok, "Programmable Switch Event of a stateless switch, not of a doorbell")
}

// doorbellReport is a call to OnDoorbell (press < 0) or to OnPress.
type doorbellReport struct {
	state DoorbellState
	press int
	err   error
}

func newDoorbellClient(t *testing.T, motion bool) (*Client, *fakeCamera, chan doorbellReport, chan motionReport) {
	cli, cam := net.Pipe()
	t.Cleanup(func() {
		_ = cli.Close()
		_ = cam.Close()
	})
	doorbells := make(chan doorbellReport, 16)
	motions := make(chan motionReport, 16)
	c := &Client{
		hap:         &hap.Client{Conn: cli, DeviceAddress: "camera"},
		Doorbell:    true,
		doorbellAID: 1,
		doorbellIID: 51,
		OnDoorbell:  func(s DoorbellState, err error) { doorbells <- doorbellReport{s, -1, err} },
		OnPress:     func(p DoorbellPress) { doorbells <- doorbellReport{DoorbellSubscribed, int(p), nil} },
	}
	if motion {
		c.Motion, c.motionAID, c.motionIID = true, 1, 41
		c.OnMotion = func(s MotionState, err error) { motions <- motionReport{s, err} }
	}
	return c, &fakeCamera{t: t, conn: cam, br: bufio.NewReader(cam)}, doorbells, motions
}

func nextDoorbell(t *testing.T, reports chan doorbellReport) doorbellReport {
	t.Helper()
	select {
	case r := <-reports:
		return r
	case <-time.After(time.Second):
		t.Fatal("no doorbell report")
		return doorbellReport{}
	}
}

func noDoorbell(t *testing.T, reports chan doorbellReport) {
	t.Helper()
	select {
	case r := <-reports:
		t.Fatalf("unexpected doorbell report: %+v", r)
	case <-time.After(100 * time.Millisecond):
	}
}

// noRequest checks that the client sends nothing more for a while.
func noRequest(t *testing.T, cam *fakeCamera) {
	t.Helper()
	_ = cam.conn.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	_, err := cam.br.ReadByte()
	require.True(t, errors.Is(err, os.ErrDeadlineExceeded), "unexpected request from the client: %v", err)
}

func startDoorbellAsync(c *Client) chan error {
	errc := make(chan error, 1)
	go func() { errc <- c.startDoorbell() }()
	return errc
}

// subscribeDoorbell plays the camera side of a successful doorbell subscription.
func subscribeDoorbell(t *testing.T, cam *fakeCamera) {
	t.Helper()
	method, uri, body := cam.request()
	require.Equal(t, "PUT", method)
	require.Equal(t, "/characteristics", uri)
	require.JSONEq(t, `{"characteristics":[{"aid":1,"iid":51,"ev":true}]}`, body)
	cam.send("HTTP/1.1 204 No Content", "")
}

func TestDoorbellSubscribesWithoutReadingAndReportsEveryPress(t *testing.T) {
	c, cam, reports, _ := newDoorbellClient(t, false)
	errc := startDoorbellAsync(c)

	subscribeDoorbell(t, cam)
	require.NoError(t, waitErr(t, errc))
	require.Equal(t, doorbellReport{DoorbellSubscribed, -1, nil}, nextDoorbell(t, reports))
	noRequest(t, cam) // a press is an event only: no initial read

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":0}]}`)
	require.Equal(t, int(DoorbellSinglePress), nextDoorbell(t, reports).press)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":0}]}`)
	require.Equal(t, int(DoorbellSinglePress), nextDoorbell(t, reports).press, "the same value again is a second press")
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":1}]}`)
	require.Equal(t, int(DoorbellDoublePress), nextDoorbell(t, reports).press)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":2}]}`)
	require.Equal(t, int(DoorbellLongPress), nextDoorbell(t, reports).press)
	noDoorbell(t, reports)

	_ = cam.conn.Close()
	require.Equal(t, doorbellReport{DoorbellUnknown, -1, nil}, nextDoorbell(t, reports), "connection closed")
}

func TestDoorbellIgnoresOtherCharacteristicsAndValues(t *testing.T) {
	c, cam, reports, _ := newDoorbellClient(t, false)
	errc := startDoorbellAsync(c)
	subscribeDoorbell(t, cam)
	require.NoError(t, waitErr(t, errc))
	require.Equal(t, DoorbellSubscribed, nextDoorbell(t, reports).state)

	for _, body := range []string{
		`{"characteristics":[{"aid":1,"iid":52,"value":0}]}`,
		`{"characteristics":[{"aid":2,"iid":51,"value":0}]}`,
		`{"characteristics":[{"aid":1,"iid":51,"value":3}]}`,
		`{"characteristics":[{"aid":1,"iid":51,"value":null}]}`,
		`{"characteristics":[{"aid":1,"iid":51,"value":true}]}`,
		`{"characteristics":[{"aid":1,"iid":51,"value":"0"}]}`,
		`not json`,
	} {
		cam.send("EVENT/1.0 200 OK", body)
	}
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":2}]}`)
	require.Equal(t, int(DoorbellLongPress), nextDoorbell(t, reports).press, "only the last notification is a press")
	noDoorbell(t, reports)
}

func TestDoorbellSubscriptionRefused(t *testing.T) {
	c, cam, reports, _ := newDoorbellClient(t, false)
	errc := startDoorbellAsync(c)

	_, _, _ = cam.request()
	cam.send("HTTP/1.1 207 Multi-Status", `{"characteristics":[{"aid":1,"iid":51,"status":-70406}]}`)

	require.Error(t, waitErr(t, errc))
	noDoorbell(t, reports)
}

func TestDoorbellWithoutButtonSendsNothing(t *testing.T) {
	c, cam, reports, _ := newDoorbellClient(t, false)
	c.doorbellIID = 0 // GetMedias found no doorbell button

	require.Error(t, waitErr(t, startDoorbellAsync(c)))
	noRequest(t, cam)
	noDoorbell(t, reports)
}

// The camera of the stream has both options: one connection, one listener,
// a notification that holds both characteristics reaches both.
func TestDoorbellAndMotionShareTheConnection(t *testing.T) {
	c, cam, doorbells, motions := newDoorbellClient(t, true)
	go c.background()

	subscribe(t, cam, "0") // motion first, with its initial read
	require.Equal(t, MotionClear, nextState(t, motions))
	subscribeDoorbell(t, cam)
	require.Equal(t, DoorbellSubscribed, nextDoorbell(t, doorbells).state)

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1},{"aid":1,"iid":51,"value":0}]}`)
	require.Equal(t, MotionDetected, nextState(t, motions))
	require.Equal(t, int(DoorbellSinglePress), nextDoorbell(t, doorbells).press)

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":0}]}`)
	require.Equal(t, int(DoorbellSinglePress), nextDoorbell(t, doorbells).press)
	select {
	case r := <-motions:
		t.Fatalf("a press was taken for motion: %v", r.state)
	case <-time.After(100 * time.Millisecond):
	}

	_ = cam.conn.Close()
	require.Equal(t, MotionUnknown, nextState(t, motions), "connection closed")
	require.Equal(t, doorbellReport{DoorbellUnknown, -1, nil}, nextDoorbell(t, doorbells))
}

// A refused doorbell leaves the motion working, and the reverse.
func TestDoorbellRefusedKeepsMotion(t *testing.T) {
	c, cam, doorbells, motions := newDoorbellClient(t, true)
	go c.background()

	subscribe(t, cam, "0")
	require.Equal(t, MotionClear, nextState(t, motions))
	_, _, _ = cam.request()
	cam.send("HTTP/1.1 207 Multi-Status", `{"characteristics":[{"aid":1,"iid":51,"status":-70406}]}`)
	r := nextDoorbell(t, doorbells)
	require.Equal(t, DoorbellUnknown, r.state)
	require.Error(t, r.err, "the refusal is reported with its reason")

	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`)
	require.Equal(t, MotionDetected, nextState(t, motions))
}

// Without the motion option, a notification of Motion Detected is not a
// motion state: the motion characteristic of the camera is not followed.
func TestDoorbellOnlyIgnoresMotion(t *testing.T) {
	c, cam, doorbells, motions := newDoorbellClient(t, false)
	c.OnMotion = func(s MotionState, err error) { motions <- motionReport{s, err} }
	go c.background()

	subscribeDoorbell(t, cam)
	require.Equal(t, DoorbellSubscribed, nextDoorbell(t, doorbells).state)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":0,"iid":0,"value":1}]}`)
	cam.send("EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":51,"value":0}]}`)
	require.Equal(t, int(DoorbellSinglePress), nextDoorbell(t, doorbells).press)
	select {
	case r := <-motions:
		t.Fatalf("motion reported without the motion option: %v", r.state)
	default:
	}
}

// A subscription answered just before the connection closes must not leave
// the state subscribed after the unknown of the close.
func TestDoorbellNoSubscribedAfterClose(t *testing.T) {
	c, cam, reports, _ := newDoorbellClient(t, false)
	c.listen()
	_ = cam.conn.Close()
	require.Equal(t, doorbellReport{DoorbellUnknown, -1, nil}, nextDoorbell(t, reports))

	c.reportDoorbell(DoorbellSubscribed, nil) // startDoorbell, late
	noDoorbell(t, reports)
}
