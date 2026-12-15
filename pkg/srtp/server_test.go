package srtp

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// rtpBytes builds a plain RTP header (12 bytes) with the given payload type and SSRC,
// then a payload: not encrypted, so a session rejects it.
func rtpBytes(pt byte, ssrc uint32) []byte {
	b := make([]byte, 40)
	b[0] = 0x80
	b[1] = pt
	binary.BigEndian.PutUint32(b[8:], ssrc)
	return b
}

func TestServerCountsDroppedPackets(t *testing.T) {
	server := NewServer("127.0.0.1:0")
	session := &Session{Local: newTestEndpoint(0, 1), Remote: newTestEndpoint(9, 0x0000abcd)}
	server.AddSession(session)
	defer server.DelSession(session)
	require.NotNil(t, server.conn, "server listening")

	conn, err := net.Dial("udp", server.conn.LocalAddr().String())
	require.NoError(t, err)
	defer conn.Close()

	send := func(b []byte) {
		_, err := conn.Write(b)
		require.NoError(t, err)
	}
	send(rtpBytes(99, 0x11111111))  // unknown SSRC
	send(rtpBytes(110, 0x22222222)) // unknown SSRC, the last one
	send(rtpBytes(96, 0x0000abcd))  // other payload type
	send([]byte{0x80, 97, 0, 1})    // too short to hold an SSRC
	send(rtpBytes(99, 0x0000abcd))  // the session: not encrypted, rejected

	require.Eventually(t, func() bool {
		d := server.Drops()
		return d.UnknownSSRC == 2 && d.OtherType == 2 && session.RejectedRTP.Load() == 1
	}, time.Second, 5*time.Millisecond, "drops %+v, rejected %d", server.Drops(), session.RejectedRTP.Load())

	d := server.Drops()
	require.Equal(t, uint32(0x22222222), d.LastUnknownSSRC)
	require.Equal(t, byte(97), d.LastOtherType)
	require.Zero(t, session.ReceivedRTCP.Load())
}
