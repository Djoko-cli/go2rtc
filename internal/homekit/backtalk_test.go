package homekit

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/stretchr/testify/require"
)

func TestBackchannelLine(t *testing.T) {
	eld := &core.Codec{Name: core.CodecELD, ClockRate: 16000, Channels: 1}
	require.Equal(t, "[homekit] stream cam: backchannel ELD/16000 attached",
		backchannelLine("cam", homekit.BackchannelReport{Codec: eld, Attached: true}))
	require.Equal(t, "[homekit] stream cam: backchannel ELD/16000 talk ended: sent 66 packets (session 132), "+
		"camera receiver reports 2 (highest seq 70100, lost 1)",
		backchannelLine("cam", homekit.BackchannelReport{Codec: eld, Sent: 66, SessionSent: 132, CameraReports: 2, HighestSeq: 70100, Lost: 1}))
}

func TestSetOptionsLogsTheBackchannel(t *testing.T) {
	client := &homekit.Client{}
	setOptions(client, testSource("02:00:00:00:00:27"), "")
	require.NotNil(t, client.OnBackchannel, "two-way audio is logged without any option")
	require.NoError(t, client.Stop())
}
