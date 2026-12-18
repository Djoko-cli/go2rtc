package srtp

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

type Session struct {
	Local  *Endpoint
	Remote *Endpoint

	OnReadRTP func(packet *rtp.Packet)

	Recv int // bytes recv
	Send int // bytes send

	conn net.PacketConn // local conn endpoint

	PayloadType  uint8
	RTCPInterval time.Duration

	senderRTCP rtcp.SenderReport
	senderTime time.Time

	RejectedRTP  atomic.Int64 // RTP packets of this session that failed to decrypt or to parse
	ReceivedRTCP atomic.Int64 // RTCP packets of this session decrypted

	// sender reports of the remote side: how many, and the packets and bytes it says it sent
	SenderReports atomic.Int64
	SentPackets   atomic.Uint32
	SentOctets    atomic.Uint32

	// what the remote side says it received from this session: reception report blocks about the
	// local SSRC, in its sender or receiver reports (how many, and the last values)
	PeerReports    atomic.Int64
	PeerHighestSeq atomic.Uint32 // extended highest sequence number received
	PeerLost       atomic.Uint32 // cumulative number of packets lost

	SentRTP atomic.Int64 // RTP packets sent by WriteRTP

	// protects the local SRTP context (pion Context has no concurrency protection),
	// used by WriteRTP (sender goroutine) and WriteRTCP (server goroutine, receiver reports)
	mu sync.Mutex
}

type Endpoint struct {
	Addr       string
	Port       uint16
	MasterKey  []byte
	MasterSalt []byte
	SSRC       uint32

	addr net.Addr
	srtp *srtp.Context
}

func (e *Endpoint) init() (err error) {
	e.addr = &net.UDPAddr{IP: net.ParseIP(e.Addr), Port: int(e.Port)}
	e.srtp, err = srtp.CreateContext(e.MasterKey, e.MasterSalt, profile(e.MasterKey))
	return
}

func profile(key []byte) srtp.ProtectionProfile {
	switch len(key) {
	case 16:
		return srtp.ProtectionProfileAes128CmHmacSha1_80
		//case 32:
		//	return srtp.ProtectionProfileAes256CmHmacSha1_80
	}
	return 0
}

func (s *Session) init() error {
	if err := s.Local.init(); err != nil {
		return err
	}
	if err := s.Remote.init(); err != nil {
		return err
	}

	s.senderRTCP.SSRC = s.Local.SSRC
	s.senderTime = time.Now().Add(s.RTCPInterval)

	return nil
}

func (s *Session) WriteRTP(packet *rtp.Packet) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.Local.srtp == nil || s.conn == nil {
		return 0, nil // before init call or session not added to the server
	}

	if now := time.Now(); now.After(s.senderTime) {
		s.senderRTCP.NTPTime = uint64(now.UnixNano())
		s.senderTime = now.Add(s.RTCPInterval)
		_, _ = s.writeRTCP(&s.senderRTCP)
	}

	clone := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         packet.Marker,
			PayloadType:    s.PayloadType,
			SequenceNumber: packet.SequenceNumber,
			Timestamp:      packet.Timestamp,
			SSRC:           s.Local.SSRC,
		},
		Payload: packet.Payload,
	}

	b, err := clone.Marshal()
	if err != nil {
		return 0, err
	}

	s.senderRTCP.PacketCount++
	s.senderRTCP.RTPTime = clone.Timestamp
	s.senderRTCP.OctetCount += uint32(len(clone.Payload))

	if b, err = s.Local.srtp.EncryptRTP(nil, b, nil); err != nil {
		return 0, err
	}

	n, err := s.conn.WriteTo(b, s.Remote.addr)
	if err == nil {
		s.SentRTP.Add(1)
	}
	return n, err
}

func (s *Session) WriteRTCP(packet rtcp.Packet) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.writeRTCP(packet)
}

func (s *Session) writeRTCP(packet rtcp.Packet) (int, error) {
	if s.Local.srtp == nil || s.conn == nil {
		return 0, nil // before init call or session not added to the server
	}

	b, err := packet.Marshal()
	if err != nil {
		return 0, err
	}
	b, err = s.Local.srtp.EncryptRTCP(nil, b, nil)
	if err != nil {
		return 0, err
	}
	return s.conn.WriteTo(b, s.Remote.addr)
}

func (s *Session) ReadRTP(b []byte) {
	packet := &rtp.Packet{}

	b, err := s.Remote.srtp.DecryptRTP(nil, b, &packet.Header)
	if err != nil {
		s.RejectedRTP.Add(1)
		return
	}

	if err = packet.Unmarshal(b); err != nil {
		s.RejectedRTP.Add(1)
		return
	}

	if s.OnReadRTP != nil {
		s.OnReadRTP(packet)
	}
}

func (s *Session) ReadRTCP(b []byte) {
	header := rtcp.Header{}
	b, err := s.Remote.srtp.DecryptRTCP(nil, b, &header)
	if err != nil {
		return
	}
	s.ReceivedRTCP.Add(1)

	packets, err := rtcp.Unmarshal(b)
	if err == nil {
		s.readReceptionReports(packets)
	}

	if header.Type != rtcp.TypeSenderReport {
		return
	}

	// what the remote side says it sent: a camera that sends video the network loses
	// tells apart from a camera that sends nothing
	if err == nil && len(packets) > 0 {
		if report, ok := packets[0].(*rtcp.SenderReport); ok {
			s.SenderReports.Add(1)
			s.SentPackets.Store(report.PacketCount)
			s.SentOctets.Store(report.OctetCount)
		}
	}

	receiverRTCP := rtcp.ReceiverReport{SSRC: s.Local.SSRC}
	_, _ = s.WriteRTCP(&receiverRTCP)
}

// readReceptionReports keeps what the remote side says it received from this session: the
// reception report blocks about the local SSRC, in its sender or receiver reports.
func (s *Session) readReceptionReports(packets []rtcp.Packet) {
	for _, packet := range packets {
		var reports []rtcp.ReceptionReport
		switch p := packet.(type) {
		case *rtcp.SenderReport:
			reports = p.Reports
		case *rtcp.ReceiverReport:
			reports = p.Reports
		}
		for _, report := range reports {
			if report.SSRC == s.Local.SSRC {
				s.PeerReports.Add(1)
				s.PeerHighestSeq.Store(report.LastSequenceNumber)
				s.PeerLost.Store(report.TotalLost)
			}
		}
	}
}
