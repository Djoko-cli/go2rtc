package homekit

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
)

// A camera can close a HAP connection that stays idle, and the stream with
// it: about 23 min 30 s on a Logitech Circle View (firmware 8.2.64), then the
// stream restarts and the recording has a hole. A periodic read of a plain
// characteristic keeps the connection, and the stream, alive.

const (
	typeAccessoryInformation = "3E"
	typeName                 = "23"

	KeepAliveMin = 10 * time.Second // shorter periods are refused by the stream option
	KeepAliveMax = time.Hour        // longer periods too

	keepAliveMaxFailures = 3 // error answers in a row before giving up
)

// errKeepAliveAnswer: the camera answered the read with an error status, the
// connection is alive.
var errKeepAliveAnswer = errors.New("homekit: keepalive: error answer")

// keepAliveCharacteristic finds the Name of the Accessory Information service:
// every HAP accessory has it, and reading it changes nothing.
func keepAliveCharacteristic(acc *hap.Accessory) (aid, iid uint64, ok bool) {
	serv := acc.GetService(typeAccessoryInformation)
	if serv == nil {
		return 0, 0, false
	}
	char := serv.GetCharacter(typeName)
	if char == nil {
		return 0, 0, false
	}
	return uint64(acc.AID), char.IID, true
}

// background talks to the camera after the stream has started: the motion
// and doorbell subscriptions, then the keep-alive. One goroutine, so the requests on the
// HAP connection never overlap: Do pairs answers with requests by their
// order only, it takes one caller at a time.
func (c *Client) background() {
	if c.Motion {
		// a camera that does not answer must not hold the stream
		if err := c.startMotion(); err != nil {
			c.reportMotion(MotionUnknown, err)
		}
	}
	if c.Doorbell {
		if err := c.startDoorbell(); err != nil {
			c.reportDoorbell(DoorbellUnknown, err)
		}
	}

	if c.KeepAlive <= 0 || c.aliveIID == 0 {
		return
	}
	if err := c.keepAlive(c.done()); err != nil {
		c.reportKeepAlive(err)
	}
}

// keepAlive reads the keep-alive characteristic every KeepAlive, until stop
// is closed, the connection is lost, or the camera answers with an error
// keepAliveMaxFailures times in a row. Each error answer before that is
// reported to OnKeepAlive, as each successful read. A failure after stop is the closing
// connection, not an error.
func (c *Client) keepAlive(stop <-chan struct{}) error {
	ticker := time.NewTicker(c.KeepAlive)
	defer ticker.Stop()

	path := fmt.Sprintf("%s?id=%d.%d", hap.PathCharacteristics, c.aliveAID, c.aliveIID)
	failures := 0
	for {
		select {
		case <-stop:
			return nil
		case <-ticker.C:
		}

		err := c.readKeepAlive(path)
		if err == nil {
			failures = 0
			c.reportKeepAlive(nil)
			continue
		}
		select {
		case <-stop:
			return nil
		default:
		}
		if !errors.Is(err, errKeepAliveAnswer) {
			return err // the connection is lost
		}
		if failures++; failures >= keepAliveMaxFailures {
			return err
		}
		c.reportKeepAlive(err)
	}
}

func (c *Client) reportKeepAlive(err error) {
	if c.OnKeepAlive != nil {
		c.OnKeepAlive(err)
	}
}

// readKeepAlive reads the whole answer, even an error one, so that the next
// answer starts at its first byte.
func (c *Client) readKeepAlive(path string) error {
	c.hapMu.Lock()
	defer c.hapMu.Unlock()
	res, err := c.hap.Get(path)
	if res == nil {
		return err // no answer
	}
	if _, rerr := io.Copy(io.Discard, res.Body); rerr != nil {
		return rerr
	}
	if err != nil {
		return fmt.Errorf("%w: %s", errKeepAliveAnswer, res.Status)
	}
	return nil
}

// done is closed when the producer stops.
func (c *Client) done() chan struct{} {
	c.doneOnce.Do(func() { c.doneCh = make(chan struct{}) })
	return c.doneCh
}

func (c *Client) stopBackground() {
	c.stopOnce.Do(func() { close(c.done()) })
}
