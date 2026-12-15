package srtp

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/srtp/v3"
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

// The sender reports of the camera say how many packets it sent: they are kept, so a
// camera that sends video the network loses can be told apart from one that sends none.
func TestSessionKeepsTheRemoteSenderReport(t *testing.T) {
	session := &Session{Local: newTestEndpoint(0, 1), Remote: newTestEndpoint(9, 0x0000abcd)}
	require.NoError(t, session.init())

	// the camera side: the same keys as the remote endpoint
	camera, err := srtp.CreateContext(session.Remote.MasterKey, session.Remote.MasterSalt, profile(session.Remote.MasterKey))
	require.NoError(t, err)

	send := func(p rtcp.Packet) {
		b, err := p.Marshal()
		require.NoError(t, err)
		enc, err := camera.EncryptRTCP(nil, b, nil)
		require.NoError(t, err)
		session.ReadRTCP(enc)
	}
	send(&rtcp.SenderReport{SSRC: 0x0000abcd, PacketCount: 100, OctetCount: 120000})
	send(&rtcp.ReceiverReport{SSRC: 0x0000abcd}) // not a sender report
	send(&rtcp.SenderReport{SSRC: 0x0000abcd, PacketCount: 250, OctetCount: 300000})

	require.Equal(t, int64(3), session.ReceivedRTCP.Load())
	require.Equal(t, int64(2), session.SenderReports.Load())
	require.Equal(t, uint32(250), session.SentPackets.Load(), "the last report")
	require.Equal(t, uint32(300000), session.SentOctets.Load())
}

func TestServerKeepsATableOfUnknownSSRCs(t *testing.T) {
	server := NewServer("127.0.0.1:0")
	session := &Session{Local: newTestEndpoint(0, 1), Remote: newTestEndpoint(9, 0x0000abcd)}
	server.AddSession(session)
	defer server.DelSession(session)

	conn, err := net.Dial("udp", server.conn.LocalAddr().String())
	require.NoError(t, err)
	defer conn.Close()

	start := time.Now()
	rtcpBytes := func(ssrc uint32) []byte {
		b := make([]byte, 28)
		b[0], b[1] = 0x80, 200 // sender report
		binary.BigEndian.PutUint32(b[4:], ssrc)
		return b
	}
	for i := 0; i < 3; i++ {
		_, _ = conn.Write(rtpBytes(0x80|110, 0xaa6ca055)) // audio with the marker bit
	}
	_, _ = conn.Write(rtcpBytes(0xaa6ca055))
	_, _ = conn.Write(rtcpBytes(0x00000002))

	require.Eventually(t, func() bool { return server.Drops().UnknownSSRC == 5 }, time.Second, 5*time.Millisecond)

	list := server.UnknownSince(start)
	require.Len(t, list, 2)
	require.Equal(t, uint32(0xaa6ca055), list[0].SSRC, "the most packets first")
	require.Equal(t, int64(3), list[0].RTP)
	require.Equal(t, int64(1), list[0].RTCP)
	require.Equal(t, conn.LocalAddr().String(), list[0].From)
	require.False(t, list[0].Last.Before(list[0].First))
	require.Equal(t, uint32(2), list[1].SSRC)
	require.Equal(t, byte(200), list[1].PayloadType)

	require.Empty(t, server.UnknownSince(time.Now().Add(time.Hour)), "only the SSRCs seen since the time asked")

	for i := 0; i < maxUnknown+10; i++ {
		_, _ = conn.Write(rtpBytes(99, uint32(0x10000+i)))
	}
	require.Eventually(t, func() bool { return server.Drops().UnknownSSRC == int64(5+maxUnknown+10) }, time.Second, 5*time.Millisecond)
	require.Len(t, server.UnknownSince(start), maxUnknown, "the table is bounded, the drops are still counted")
}
