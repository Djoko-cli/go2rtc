package hap

import (
	"bufio"
	"errors"
	"io"
	"net/http"
)

const (
	MimeTLV8 = "application/pairing+tlv8"
	MimeJSON = "application/hap+json"

	PathPairSetup       = "/pair-setup"
	PathPairVerify      = "/pair-verify"
	PathPairings        = "/pairings"
	PathAccessories     = "/accessories"
	PathCharacteristics = "/characteristics"
	PathResource        = "/resource"
)

// Do sends a request and returns its answer. Answers are paired with requests
// by their order only: one caller at a time.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	if c.res == nil {
		if c.reader == nil {
			c.reader = bufio.NewReader(c.Conn) // as ListenEvents: a client built without Dial
		}
		if err := req.Write(c.Conn); err != nil {
			return nil, err
		}
		return http.ReadResponse(c.reader, req)
	}

	// the events reader delivers the response: it is expected before the
	// request is sent, so the reader never drops it
	c.pending.Add(1)
	if err := req.Write(c.Conn); err != nil {
		c.pending.Add(-1)
		return nil, err
	}
	res, ok := <-c.res
	if !ok {
		return nil, c.err // written by the reader before close(c.res)
	}
	return res, nil
}

func (c *Client) Request(method, path, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(method, "http://"+c.DeviceAddress+path, body)
	if err != nil {
		return nil, err
	}

	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	res, err := c.Do(req)
	if err == nil && res.StatusCode >= http.StatusBadRequest {
		err = errors.New("hap: wrong http status: " + res.Status)
	}

	return res, err
}

func (c *Client) Get(path string) (*http.Response, error) {
	return c.Request("GET", path, "", nil)
}

func (c *Client) Post(path, contentType string, body io.Reader) (*http.Response, error) {
	return c.Request("POST", path, contentType, body)
}

func (c *Client) Put(path, contentType string, body io.Reader) (*http.Response, error) {
	return c.Request("PUT", path, contentType, body)
}

const ProtoEvent = "EVENT/1.0"

func ReadResponse(r *bufio.Reader, req *http.Request) (*http.Response, error) {
	b, err := r.Peek(9)
	if err != nil {
		return nil, err
	}

	if string(b) != ProtoEvent {
		return http.ReadResponse(r, req)
	}

	copy(b, "HTTP/1.1 ")

	res, err := http.ReadResponse(r, req)
	if err != nil {
		return nil, err
	}

	res.Proto = ProtoEvent

	return res, nil
}

func WriteEvent(w io.Writer, res *http.Response) error {
	return res.Write(&eventWriter{w: w})
}

type eventWriter struct {
	w    io.Writer
	done bool
}

func (e *eventWriter) Write(p []byte) (n int, err error) {
	if !e.done {
		p = append([]byte("EVENT/1.0"), p[8:]...)
		e.done = true
	}
	return e.w.Write(p)
}
