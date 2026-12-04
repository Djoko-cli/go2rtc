package hap

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// writeMessage writes one HAP message (response or EVENT/1.0) with a JSON body.
func writeMessage(w io.Writer, status, body string) {
	_, _ = fmt.Fprintf(w, "%s\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", status, len(body), body)
}

// A notification that arrives before the response to a request must go to
// the event callback, and the response to the request.
func TestListenEventsSplitsResponsesAndEvents(t *testing.T) {
	cli, cam := net.Pipe()
	defer cli.Close()
	defer cam.Close()

	client := &Client{Conn: cli, DeviceAddress: "camera"}
	events := make(chan string, 4)
	done := client.ListenEvents(func(res *http.Response) {
		body, _ := io.ReadAll(res.Body)
		events <- string(body)
	})

	const event = `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`
	const reply = `{"characteristics":[{"aid":1,"iid":41,"value":0}]}`
	go func() {
		req, err := http.ReadRequest(bufio.NewReader(cam))
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		writeMessage(cam, "EVENT/1.0 200 OK", event)
		writeMessage(cam, "HTTP/1.1 200 OK", reply)
	}()

	res, err := client.Get(PathCharacteristics + "?id=1.41")
	require.NoError(t, err)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, reply, string(body))

	select {
	case got := <-events:
		require.Equal(t, event, got)
	case <-time.After(time.Second):
		t.Fatal("no event received")
	}

	_ = cam.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("done not closed after the connection closed")
	}
}

// The reader writes its error at every message: Do must not read it while
// the reader runs, when a notification follows a response at once (-race).
func TestListenEventsResponseThenEventBurst(t *testing.T) {
	cli, cam := net.Pipe()
	defer cli.Close()
	defer cam.Close()

	client := &Client{Conn: cli, DeviceAddress: "camera"}
	client.ListenEvents(func(*http.Response) {})

	go func() {
		br := bufio.NewReader(cam)
		for {
			req, err := http.ReadRequest(br)
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, req.Body)
			writeMessage(cam, "HTTP/1.1 200 OK", `{"characteristics":[]}`)
			writeMessage(cam, "EVENT/1.0 200 OK", `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`)
		}
	}()

	for i := 0; i < 300; i++ {
		res, err := client.Get(PathCharacteristics + "?id=1.41")
		require.NoError(t, err)
		_, _ = io.ReadAll(res.Body)
	}
}

// A response nobody waits for must not block the reader: the notification
// that follows is delivered, and done closes with the connection.
func TestListenEventsDropsUnsolicitedResponse(t *testing.T) {
	cli, cam := net.Pipe()
	defer cli.Close()
	defer cam.Close()

	client := &Client{Conn: cli, DeviceAddress: "camera"}
	events := make(chan string, 4)
	done := client.ListenEvents(func(res *http.Response) {
		body, _ := io.ReadAll(res.Body)
		events <- string(body)
	})

	const event = `{"characteristics":[{"aid":1,"iid":41,"value":1}]}`
	go func() {
		writeMessage(cam, "HTTP/1.1 200 OK", `{"characteristics":[]}`) // nobody asked
		writeMessage(cam, "EVENT/1.0 200 OK", event)
	}()

	select {
	case got := <-events:
		require.Equal(t, event, got)
	case <-time.After(time.Second):
		t.Fatal("the notification after an unsolicited response was not delivered")
	}

	_ = cam.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("done not closed after the connection closed")
	}
}
