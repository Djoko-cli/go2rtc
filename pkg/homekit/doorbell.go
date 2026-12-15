package homekit

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/AlexxIT/go2rtc/pkg/hap"
)

// DoorbellState is the state of the subscription to the doorbell button.
type DoorbellState byte

const (
	DoorbellUnknown    DoorbellState = iota // not subscribed, no doorbell, subscription refused, or connection closed
	DoorbellSubscribed                      // every press is reported
)

// DoorbellPress is a value of the Programmable Switch Event characteristic.
type DoorbellPress byte

const (
	DoorbellSinglePress DoorbellPress = 0
	DoorbellDoublePress DoorbellPress = 1
	DoorbellLongPress   DoorbellPress = 2
)

const (
	typeDoorbell                = "121"
	typeProgrammableSwitchEvent = "73"
)

// doorbellCharacteristic finds Programmable Switch Event in the Doorbell service.
func doorbellCharacteristic(acc *hap.Accessory) (aid, iid uint64, ok bool) {
	serv := acc.GetService(typeDoorbell)
	if serv == nil {
		return 0, 0, false
	}
	char := serv.GetCharacter(typeProgrammableSwitchEvent)
	if char == nil {
		return 0, 0, false
	}
	return uint64(acc.AID), char.IID, true
}

// startDoorbell subscribes to the doorbell button on the HAP connection of
// the stream. A press is an event only: its value is never read (HAP answers
// null). From then on OnPress receives every press, and OnDoorbell
// DoorbellUnknown when the connection stops.
func (c *Client) startDoorbell() error {
	if c.doorbellIID == 0 {
		return errors.New("homekit: camera without doorbell")
	}

	c.listen()

	body := fmt.Sprintf(`{"characteristics":[{"aid":%d,"iid":%d,"ev":true}]}`, c.doorbellAID, c.doorbellIID)
	c.hapMu.Lock()
	res, err := c.hap.Put(hap.PathCharacteristics, hap.MimeJSON, strings.NewReader(body))
	if err == nil {
		err = subscribed(res)
	}
	c.hapMu.Unlock()
	if err != nil {
		return err
	}
	c.reportDoorbell(DoorbellSubscribed, nil)
	return nil
}

// listen reads the connection in the background, once for the motion and the
// doorbell: the HAP client takes a single events listener. When the
// connection stops, both states become unknown.
func (c *Client) listen() {
	c.listenOnce.Do(func() {
		done := c.hap.ListenEvents(c.event)
		go func() {
			<-done
			c.reportMotion(MotionUnknown, nil)
			c.doorbellMu.Lock()
			c.eventsClosed = true // a subscription answered just before the close must not report subscribed after it
			c.doorbellMu.Unlock()
			c.reportDoorbell(DoorbellUnknown, nil)
		}()
	})
}

// event dispatches a notification: it can hold several characteristics.
func (c *Client) event(res *http.Response) {
	var v hap.JSONCharacters
	if err := json.NewDecoder(res.Body).Decode(&v); err != nil {
		return
	}
	for _, char := range v.Value {
		c.motionValue(uint64(char.AID), char.IID, char.Value, false)
		c.doorbellValue(uint64(char.AID), char.IID, char.Value)
	}
}

// doorbellValue reports each notification of the doorbell button as a press:
// two presses with the same value are two presses.
func (c *Client) doorbellValue(aid, iid uint64, value any) {
	if c.doorbellIID == 0 || aid != c.doorbellAID || iid != c.doorbellIID {
		return
	}
	var press DoorbellPress
	switch value {
	case float64(0):
		press = DoorbellSinglePress
	case float64(1):
		press = DoorbellDoublePress
	case float64(2):
		press = DoorbellLongPress
	default:
		return
	}

	c.doorbellMu.Lock()
	defer c.doorbellMu.Unlock()
	if c.OnPress != nil {
		c.OnPress(press)
	}
}

// reportDoorbell serializes the calls to OnDoorbell and OnPress. Once the
// connection is closed, the state stays unknown.
func (c *Client) reportDoorbell(state DoorbellState, err error) {
	c.doorbellMu.Lock()
	defer c.doorbellMu.Unlock()
	if state == DoorbellSubscribed && c.eventsClosed {
		return
	}
	if c.OnDoorbell != nil {
		c.OnDoorbell(state, err)
	}
}
