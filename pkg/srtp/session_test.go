package srtp

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	pionsrtp "github.com/pion/srtp/v3"
	"github.com/stretchr/testify/require"
)

func newTestEndpoint(port int, ssrc uint32) *Endpoint {
	return &Endpoint{
		Addr:       "127.0.0.1",
		Port:       uint16(port),
		MasterKey:  []byte(core.RandString(16, 0)),
		MasterSalt: []byte(core.RandString(14, 0)),
		SSRC:       ssrc,
	}
}

func TestSessionNotAdded(t *testing.T) {
	session := &Session{Local: newTestEndpoint(0, 1), Remote: newTestEndpoint(9, 2)}
	require.NoError(t, session.init()) // init OK, but no connection (not added to a server)

	n, err := session.WriteRTP(&rtp.Packet{Payload: []byte{1}})
	require.NoError(t, err)
	require.Zero(t, n)

	n, err = session.WriteRTCP(&rtcp.ReceiverReport{SSRC: 1})
	require.NoError(t, err)
	require.Zero(t, n)
}

// WriteRTP (sender goroutine) and WriteRTCP (server goroutine, receiver reports)
// share the same SRTP context, run with -race
func TestSessionConcurrentWrite(t *testing.T) {
	remote, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer remote.Close()

	go func() {
		buf := make([]byte, 1500)
		for {
			if _, _, err := remote.ReadFrom(buf); err != nil {
				return
			}
		}
	}()

	server := NewServer("127.0.0.1:0")
	session := &Session{
		Local:        newTestEndpoint(0, 1),
		Remote:       newTestEndpoint(remote.LocalAddr().(*net.UDPAddr).Port, 2),
		PayloadType:  110,
		RTCPInterval: time.Millisecond, // sender reports from WriteRTP
	}
	server.AddSession(session)
	defer server.DelSession(session)

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := 0; seq < 300; seq++ {
				_, _ = session.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: uint16(seq)}, Payload: []byte{1, 2, 3}})
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			_, _ = session.WriteRTCP(&rtcp.ReceiverReport{SSRC: 1})
		}
	}()
	wg.Wait()
}

// newReportSession: a session added to a server, the context the remote side (the camera) encrypts
// its RTCP with, and the remote socket that gets the replies
func newReportSession(t *testing.T) (*Session, *pionsrtp.Context, net.PacketConn) {
	remote, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = remote.Close() })

	server := NewServer("127.0.0.1:0")
	session := &Session{
		Local:        newTestEndpoint(0, 1),
		Remote:       newTestEndpoint(remote.LocalAddr().(*net.UDPAddr).Port, 2),
		PayloadType:  110,
		RTCPInterval: time.Hour,
	}
	server.AddSession(session)
	t.Cleanup(func() { server.DelSession(session) })

	ctx, err := pionsrtp.CreateContext(session.Remote.MasterKey, session.Remote.MasterSalt, pionsrtp.ProtectionProfileAes128CmHmacSha1_80)
	require.NoError(t, err)
	return session, ctx, remote
}

func encryptRTCP(t *testing.T, ctx *pionsrtp.Context, raw []byte) []byte {
	b, err := ctx.EncryptRTCP(nil, raw, nil)
	require.NoError(t, err)
	return b
}

func marshalRTCP(t *testing.T, packets ...rtcp.Packet) []byte {
	raw, err := rtcp.Marshal(packets)
	require.NoError(t, err)
	return raw
}

func replied(remote net.PacketConn) bool {
	_ = remote.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err := remote.ReadFrom(make([]byte, 1500))
	return err == nil
}

func TestSessionReceptionReports(t *testing.T) {
	session, ctx, remote := newReportSession(t)

	// a sender report of the camera with a block about our stream (local SSRC 1)
	session.ReadRTCP(encryptRTCP(t, ctx, marshalRTCP(t, &rtcp.SenderReport{SSRC: 2, PacketCount: 50,
		Reports: []rtcp.ReceptionReport{{SSRC: 1, LastSequenceNumber: 70000, TotalLost: 3}}})))
	require.Equal(t, int64(1), session.PeerReports.Load())
	require.Equal(t, uint32(70000), session.PeerHighestSeq.Load())
	require.Equal(t, uint32(3), session.PeerLost.Load())
	require.Equal(t, int64(1), session.SenderReports.Load(), "the sender report is read as before")
	require.Equal(t, uint32(50), session.SentPackets.Load())
	require.True(t, replied(remote), "a sender report gets a receiver report, as before")

	// a receiver report alone: counted, and no reply
	session.ReadRTCP(encryptRTCP(t, ctx, marshalRTCP(t, &rtcp.ReceiverReport{SSRC: 2,
		Reports: []rtcp.ReceptionReport{{SSRC: 1, LastSequenceNumber: 70100, TotalLost: 4}}})))
	require.Equal(t, int64(2), session.PeerReports.Load())
	require.Equal(t, uint32(70100), session.PeerHighestSeq.Load())
	require.Equal(t, uint32(4), session.PeerLost.Load())
	require.Equal(t, int64(1), session.SenderReports.Load())
	require.False(t, replied(remote), "no reply to a receiver report, as before")

	// a block about another stream: nothing
	session.ReadRTCP(encryptRTCP(t, ctx, marshalRTCP(t, &rtcp.ReceiverReport{SSRC: 2,
		Reports: []rtcp.ReceptionReport{{SSRC: 99, LastSequenceNumber: 5, TotalLost: 9}}})))
	require.Equal(t, int64(2), session.PeerReports.Load())
	require.Equal(t, uint32(70100), session.PeerHighestSeq.Load())
	require.Equal(t, uint32(4), session.PeerLost.Load())

	// decrypted, but too short for its length: nothing, and no panic
	require.NotPanics(t, func() {
		session.ReadRTCP(encryptRTCP(t, ctx, []byte{0x81, 0xC9, 0x00, 0x07, 0x00, 0x00, 0x00, 0x02}))
	})
	require.Equal(t, int64(2), session.PeerReports.Load())
	require.Equal(t, int64(4), session.ReceivedRTCP.Load())
}

func TestSessionCountsSentRTP(t *testing.T) {
	session, _, _ := newReportSession(t)
	for i := 0; i < 3; i++ {
		_, err := session.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: uint16(i)}, Payload: []byte{1}})
		require.NoError(t, err)
	}
	require.Equal(t, int64(3), session.SentRTP.Load())

	// not added to a server: nothing sent, nothing counted
	alone := &Session{Local: newTestEndpoint(0, 1), Remote: newTestEndpoint(9, 2)}
	require.NoError(t, alone.init())
	_, _ = alone.WriteRTP(&rtp.Packet{Payload: []byte{1}})
	require.Zero(t, alone.SentRTP.Load())
}
