package p2p

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/p2p/conn"
	p2pproto "github.com/cometbft/cometbft/proto/tendermint/p2p"
)

func TestSwitchMsgBytesFilterDropKeepsPeer(t *testing.T) {
	const filterChID = byte(0x00)
	reactors := make(map[int]*filteringTestReactor)
	sw1, sw2 := MakeSwitchPair(func(i int, sw *Switch) *Switch {
		sw.SetAddrBook(&AddrBookMock{Addrs: make(map[string]struct{}), OurAddrs: make(map[string]struct{})})
		var rejectErr error
		if i == 1 {
			rejectErr = fmt.Errorf("late: %w", ErrDropMsg)
		}
		r := newFilteringTestReactor(
			[]*conn.ChannelDescriptor{{ID: filterChID, Priority: 10, MessageType: &p2pproto.Message{}}},
			filterChID, rejectErr)
		reactors[i] = r
		sw.AddReactor("filterTest", r)
		return sw
	})
	t.Cleanup(func() { _ = sw1.Stop(); _ = sw2.Stop() })

	msg := &p2pproto.PexAddrs{Addrs: []p2pproto.NetAddress{{ID: "1"}}}
	for i := 0; i < 3; i++ {
		sw1.Broadcast(Envelope{ChannelID: filterChID, Message: msg})
	}
	require.Eventually(t, func() bool { return reactors[1].filterCalls.Load() >= 3 }, 5*time.Second, 50*time.Millisecond)

	// dropped before unmarshal, and the peer is still connected
	require.Empty(t, reactors[1].getMsgs(filterChID))
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, 1, sw2.Peers().Size())
}
