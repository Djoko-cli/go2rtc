package homekit

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/AlexxIT/go2rtc/pkg/hap"
)

// MotionState is the last known value of the camera Motion Detected characteristic.
type MotionState byte

const (
	MotionUnknown  MotionState = iota // not subscribed, subscription refused, or connection closed
	MotionClear                       // no motion
	MotionDetected                    // motion in progress
)

const (
	typeMotionSensor   = "85"
	typeMotionDetected = "22"
)

// motionCharacteristic finds Motion Detected in the Motion Sensor service.
func motionCharacteristic(acc *hap.Accessory) (aid, iid uint64, ok bool) {
	serv := acc.GetService(typeMotionSensor)
	if serv == nil {
		return 0, 0, false
	}
	char := serv.GetCharacter(typeMotionDetected)
	if char == nil {
		return 0, 0, false
	}
	return uint64(acc.AID), char.IID, true
}

// startMotion subscribes to Motion Detected notifications on the HAP
// connection of the stream, then reads the current value. From then on the
// connection is read in the background: OnMotion receives every change, then
// MotionUnknown when the connection stops.
func (c *Client) startMotion() error {
	if c.motionIID == 0 {
		return errors.New("homekit: camera without motion sensor")
	}

	done := c.hap.ListenEvents(c.motionEvent)
	go func() {
		<-done
		c.reportMotion(MotionUnknown, nil)
	}()

	body := fmt.Sprintf(`{"characteristics":[{"aid":%d,"iid":%d,"ev":true}]}`, c.motionAID, c.motionIID)
	res, err := c.hap.Put(hap.PathCharacteristics, hap.MimeJSON, strings.NewReader(body))
	if err != nil {
		return err
	}
	if err = subscribed(res); err != nil {
		return err
	}

	chars, err := c.hap.GetCharacters(fmt.Sprintf("%d.%d", c.motionAID, c.motionIID))
	if err != nil {
		return err
	}
	for _, char := range chars {
		c.motionValue(uint64(char.AID), char.IID, char.Value, true)
	}
	return nil
}

// subscribed checks the answer to the subscription: 204, or 207 with a zero
// status for every characteristic.
func subscribed(res *http.Response) error {
	switch res.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusMultiStatus:
		var v hap.JSONCharacters
		if err := json.NewDecoder(res.Body).Decode(&v); err == nil && len(v.Value) > 0 {
			ok := true
			for _, char := range v.Value {
				if status, isNum := char.Status.(float64); !isNum || status != 0 {
					ok = false
				}
			}
			if ok {
				return nil
			}
		}
	}
	return errors.New("homekit: motion subscription refused: " + res.Status)
}

func (c *Client) motionEvent(res *http.Response) {
	var v hap.JSONCharacters
	if err := json.NewDecoder(res.Body).Decode(&v); err != nil {
		return
	}
	for _, char := range v.Value {
		c.motionValue(uint64(char.AID), char.IID, char.Value, false)
	}
}

// motionValue reports a Motion Detected value: every notification, but the
// initial read only while no notification has been reported, because a
// notification is as recent as the read, or newer.
func (c *Client) motionValue(aid, iid uint64, value any, initial bool) {
	if aid != c.motionAID || iid != c.motionIID {
		return
	}
	var state MotionState
	switch value {
	case true, float64(1):
		state = MotionDetected
	case false, float64(0):
		state = MotionClear
	default:
		return
	}

	c.motionMu.Lock()
	defer c.motionMu.Unlock()
	if initial && c.motionNotified {
		return
	}
	if !initial {
		c.motionNotified = true
	}
	if c.OnMotion != nil {
		c.OnMotion(state, nil)
	}
}

// reportMotion serializes the calls to OnMotion.
func (c *Client) reportMotion(state MotionState, err error) {
	c.motionMu.Lock()
	defer c.motionMu.Unlock()
	if c.OnMotion != nil {
		c.OnMotion(state, err)
	}
}
