package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

func shortTalks(t *testing.T) {
	idle := backchannelIdle
	backchannelIdle = 100 * time.Millisecond
	t.Cleanup(func() { backchannelIdle = idle })
}

func nextReport(t *testing.T, reports <-chan BackchannelReport) BackchannelReport {
	t.Helper()
	select {
	case r := <-reports:
		return r
	case <-time.After(2 * time.Second):
		t.Fatal("no backchannel report")
		return BackchannelReport{}
	}
}

func TestBackchannelTalkReportsELD(t *testing.T) {
	shortTalks(t)
	client, cam := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)
	reports := make(chan BackchannelReport, 8)
	client.OnBackchannel = func(r BackchannelReport) { reports <- r }

	media, track := newELDTrack()
	require.NoError(t, client.AddTrack(media, nil, track))
	r := nextReport(t, reports)
	require.True(t, r.Attached)
	require.Equal(t, core.CodecELD, r.Codec.Name)

	frame := []byte{0xA1, 0xA2}
	talk := func(n int, ts uint32) {
		for i := 0; i < n; i++ {
			track.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: ts + uint32(480*i)}, Payload: eldPayload(frame)})
			cam.read()
		}
	}

	talk(3, 1000)
	// what the camera said about our stream meanwhile
	client.audioSession.PeerReports.Store(2)
	client.audioSession.PeerHighestSeq.Store(1234)
	client.audioSession.PeerLost.Store(1)

	r = nextReport(t, reports)
	require.False(t, r.Attached)
	require.Equal(t, core.CodecELD, r.Codec.Name)
	require.Equal(t, int64(3), r.Sent)
	require.Equal(t, int64(3), r.SessionSent)
	require.Equal(t, int64(2), r.CameraReports)
	require.Equal(t, uint32(1234), r.HighestSeq)
	require.Equal(t, uint32(1), r.Lost)

	// a second talk: its own count, the session total
	talk(2, 9000)
	r = nextReport(t, reports)
	require.Equal(t, int64(2), r.Sent)
	require.Equal(t, int64(5), r.SessionSent)

	select {
	case r := <-reports:
		t.Fatalf("unexpected report %+v", r)
	case <-time.After(3 * backchannelIdle):
	}
}

// the Circle View path: the same reports, the Opus packets unchanged
func TestBackchannelTalkReportsOpus(t *testing.T) {
	shortTalks(t)
	client, cam := newTestBackchannel(t)
	reports := make(chan BackchannelReport, 8)
	client.OnBackchannel = func(r BackchannelReport) { reports <- r }

	media, track := newTestTrack()
	require.NoError(t, client.AddTrack(media, nil, track))
	require.True(t, nextReport(t, reports).Attached)

	track.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: backchannelPayload})
	require.Equal(t, backchannelPayload, cam.read().Payload)

	r := nextReport(t, reports)
	require.Equal(t, core.CodecOpus, r.Codec.Name)
	require.Equal(t, int64(1), r.Sent)
}

func TestBackchannelTalkStopped(t *testing.T) {
	shortTalks(t)
	client, cam := newTestELDBackchannel(t, camera.AudioCodecSampleRate16Khz)
	reports := make(chan BackchannelReport, 8)
	client.OnBackchannel = func(r BackchannelReport) { reports <- r }

	media, track := newELDTrack()
	require.NoError(t, client.AddTrack(media, nil, track))
	require.True(t, nextReport(t, reports).Attached)

	track.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, Timestamp: 1000}, Payload: eldPayload([]byte{0xA1})})
	cam.read()
	require.NoError(t, client.Stop())

	select {
	case r := <-reports:
		t.Fatalf("report after Stop: %+v", r)
	case <-time.After(3 * backchannelIdle):
	}
}
