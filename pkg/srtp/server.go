package srtp

import (
	"encoding/binary"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type Server struct {
	address  string
	conn     net.PacketConn
	sessions map[uint32]*Session
	mu       sync.Mutex

	// packets dropped before any session, for the whole server (all cameras)
	unknownSSRC     atomic.Int64  // RTP or RTCP with an SSRC of no session
	lastUnknownSSRC atomic.Uint32 // the SSRC of the last one
	otherType       atomic.Int64  // neither RTP with payload type 99 or 110, nor RTCP
	lastOtherType   atomic.Uint32 // the second byte of the last one

	unknownMu sync.Mutex
	unknown   map[uint32]*UnknownSSRC // by SSRC, at most maxUnknown
}

// maxUnknown bounds the table of unknown SSRCs: past it, new SSRCs are only counted.
const maxUnknown = 64

// UnknownSSRC describes the packets of one SSRC that no session expects.
type UnknownSSRC struct {
	SSRC        uint32
	RTP, RTCP   int64
	PayloadType byte   // second byte of the last packet: RTP payload type with marker, or RTCP type
	From        string // address of the last packet
	First, Last time.Time
}

// UnknownSince returns the unknown SSRCs seen at or after t, the most packets first.
func (s *Server) UnknownSince(t time.Time) []UnknownSSRC {
	s.unknownMu.Lock()
	var list []UnknownSSRC
	for _, u := range s.unknown {
		if !u.Last.Before(t) {
			list = append(list, *u)
		}
	}
	s.unknownMu.Unlock()
	sort.Slice(list, func(i, j int) bool {
		if a, b := list[i].RTP+list[i].RTCP, list[j].RTP+list[j].RTCP; a != b {
			return a > b
		}
		return list[i].SSRC < list[j].SSRC
	})
	return list
}

// Drops counts the packets the server dropped before any session.
type Drops struct {
	UnknownSSRC     int64
	LastUnknownSSRC uint32
	OtherType       int64
	LastOtherType   byte
}

// Drops returns the packets dropped so far, for the whole server.
func (s *Server) Drops() Drops {
	return Drops{
		UnknownSSRC:     s.unknownSSRC.Load(),
		LastUnknownSSRC: s.lastUnknownSSRC.Load(),
		OtherType:       s.otherType.Load(),
		LastOtherType:   byte(s.lastOtherType.Load()),
	}
}

func NewServer(address string) *Server {
	return &Server{
		address:  address,
		sessions: map[uint32]*Session{},
	}
}

func (s *Server) Port() int {
	if s.conn != nil {
		return s.conn.LocalAddr().(*net.UDPAddr).Port
	}

	_, a, _ := net.SplitHostPort(s.address)
	i, _ := strconv.Atoi(a)
	return i
}

func (s *Server) AddSession(session *Session) {
	s.mu.Lock()
	defer s.mu.Unlock()

	session.mu.Lock() // init and conn are used by WriteRTP and WriteRTCP
	defer session.mu.Unlock()

	if err := session.init(); err != nil {
		return
	}

	if len(s.sessions) == 0 {
		var err error
		if s.conn, err = net.ListenPacket("udp", s.address); err != nil {
			return
		}
		go s.handle()
	}

	session.conn = s.conn

	s.sessions[session.Remote.SSRC] = session
}

func (s *Server) DelSession(session *Session) {
	s.mu.Lock()

	delete(s.sessions, session.Remote.SSRC)

	// check s.conn for https://github.com/AlexxIT/go2rtc/issues/734
	if len(s.sessions) == 0 && s.conn != nil {
		_ = s.conn.Close()
	}

	s.mu.Unlock()
}

func (s *Server) GetSession(ssrc uint32) (session *Session) {
	s.mu.Lock()
	session = s.sessions[ssrc]
	s.mu.Unlock()
	return
}

func (s *Server) handle() error {
	b := make([]byte, 2048)
	for {
		n, addr, err := s.conn.ReadFrom(b)
		if err != nil {
			return err
		}
		if n < 12 {
			s.dropOther(n, b)
			continue
		}

		// Multiplexing RTP Data and Control Packets on a Single Port
		// https://datatracker.ietf.org/doc/html/rfc5761

		switch packetType := b[1]; packetType {
		case 99, 110, 0x80 | 99, 0x80 | 110:
			// this is default position for SSRC in RTP packet
			ssrc := binary.BigEndian.Uint32(b[8:])
			if session := s.GetSession(ssrc); session != nil {
				session.ReadRTP(b[:n])
			} else {
				s.dropSSRC(ssrc)
				s.noteUnknown(ssrc, true, b[1], addr)
			}

		case 200, 201, 202, 203, 204, 205, 206, 207:
			// this is default position for SSRC in RTCP packet
			ssrc := binary.BigEndian.Uint32(b[4:])
			if session := s.GetSession(ssrc); session != nil {
				session.ReadRTCP(b[:n])
			} else {
				s.dropSSRC(ssrc)
				s.noteUnknown(ssrc, false, b[1], addr)
			}

		default:
			s.dropOther(n, b)
		}
	}
}

func (s *Server) dropSSRC(ssrc uint32) {
	s.unknownSSRC.Add(1)
	s.lastUnknownSSRC.Store(ssrc)
}

func (s *Server) noteUnknown(ssrc uint32, rtp bool, pt byte, addr net.Addr) {
	now := time.Now()
	s.unknownMu.Lock()
	defer s.unknownMu.Unlock()
	if s.unknown == nil {
		s.unknown = map[uint32]*UnknownSSRC{}
	}
	u := s.unknown[ssrc]
	if u == nil {
		if len(s.unknown) >= maxUnknown {
			return
		}
		u = &UnknownSSRC{SSRC: ssrc, First: now}
		s.unknown[ssrc] = u
	}
	if rtp {
		u.RTP++
	} else {
		u.RTCP++
	}
	u.PayloadType = pt
	if addr != nil {
		u.From = addr.String()
	}
	u.Last = now
}

func (s *Server) dropOther(n int, b []byte) {
	s.otherType.Add(1)
	if n > 1 {
		s.lastOtherType.Store(uint32(b[1]))
	}
}
