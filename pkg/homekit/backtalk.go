package homekit

import (
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// BackchannelReport describes the two-way audio of a stream: a track attached, or a talk that ended,
// with the reception reports the camera sent about it (a camera that plays our audio says it got it).
type BackchannelReport struct {
	Codec    *core.Codec // codec of the consumer track
	Attached bool        // a track was attached; the counters are zero

	Sent        int64 // packets sent to the camera during this talk
	SessionSent int64 // packets sent to the camera on the audio session of the stream

	// reception reports of the camera about the backchannel, on this session: how many, and the last values
	CameraReports    int64
	HighestSeq, Lost uint32
}

// backchannelIdle: a talk ends when no packet was sent for this long (more than the 5 s RTCP
// interval of the camera audio, so a report about the last packets can come)
var backchannelIdle = 6 * time.Second
