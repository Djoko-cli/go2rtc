package homekit

import (
	"fmt"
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
)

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
// subscription, then the keep-alive. One goroutine, so the requests on the
// HAP connection never overlap.
func (c *Client) background() {
	if c.Motion {
		// a camera that does not answer must not hold the stream
		if err := c.startMotion(); err != nil {
			c.reportMotion(MotionUnknown, err)
		}
	}

	if c.KeepAlive <= 0 || c.aliveIID == 0 {
		return
	}
	if err := c.keepAlive(c.done()); err != nil && c.OnKeepAliveError != nil {
		c.OnKeepAliveError(err)
	}
}

// keepAlive reads the keep-alive characteristic every KeepAlive, until stop
// is closed or a read fails. A failure after stop is the closing connection,
// not an error.
func (c *Client) keepAlive(stop <-chan struct{}) error {
	ticker := time.NewTicker(c.KeepAlive)
	defer ticker.Stop()

	query := fmt.Sprintf("%d.%d", c.aliveAID, c.aliveIID)
	for {
		select {
		case <-stop:
			return nil
		case <-ticker.C:
		}
		if _, err := c.hap.GetCharacters(query); err != nil {
			select {
			case <-stop:
				return nil
			default:
				return err
			}
		}
	}
}

// done is closed when the producer stops.
func (c *Client) done() chan struct{} {
	c.doneOnce.Do(func() { c.doneCh = make(chan struct{}) })
	return c.doneCh
}

func (c *Client) stopBackground() {
	c.stopOnce.Do(func() { close(c.done()) })
}
