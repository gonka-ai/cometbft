package mempool

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	cfg "github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/p2p"
	memproto "github.com/cometbft/cometbft/proto/tendermint/mempool"
)

func stopAll(t *testing.T, reactors []*Reactor, switches []*p2p.Switch) {
	t.Helper()
	for _, sw := range switches {
		_ = sw.Stop()
	}
	for _, r := range reactors {
		if r.IsRunning() {
			_ = r.Stop()
		}
	}
}

// Over real connections: a message of 64 transactions is taken, a message of
// 65 disconnects its sender before it is decoded.
func TestReactorDisconnectsAPeerThatSendsTooManyTxs(t *testing.T) {
	reactors, switches := makeAndConnectReactors(cfg.TestConfig(), 2)
	defer stopAll(t, reactors, switches)

	peers := switches[1].Peers().Copy()
	require.Len(t, peers, 1)

	txs := newUniqueTxs(maxTxsPerMsg + 1).ToSliceOfBytes()
	require.True(t, peers[0].Send(p2p.Envelope{
		ChannelID: MempoolChannel,
		Message:   &memproto.Txs{Txs: txs[:maxTxsPerMsg]},
	}))
	waitForNumTxsInMempool(maxTxsPerMsg, reactors[0].mempool)
	require.Equal(t, 1, switches[0].Peers().Size())

	require.True(t, peers[0].Send(p2p.Envelope{
		ChannelID: MempoolChannel,
		Message:   &memproto.Txs{Txs: txs},
	}))
	require.Eventually(t, func() bool { return switches[0].Peers().Size() == 0 },
		5*time.Second, 10*time.Millisecond, "the sender is still connected")
	require.Equal(t, maxTxsPerMsg, reactors[0].mempool.Size(), "a transaction of the refused message was checked")
}

// A message that decodes to no transactions cannot pass the byte filter. If one
// reaches Receive all the same, its sender is disconnected. It used to cost one
// error line in the log and nothing else.
func TestReactorDisconnectsAPeerThatSendsNoTxs(t *testing.T) {
	reactors, switches := makeAndConnectReactors(cfg.TestConfig(), 2)
	defer stopAll(t, reactors, switches)

	peers := switches[0].Peers().Copy()
	require.Len(t, peers, 1)

	reactors[0].Receive(p2p.Envelope{
		ChannelID: MempoolChannel,
		Src:       peers[0],
		Message:   &memproto.Txs{},
	})
	require.Eventually(t, func() bool { return switches[0].Peers().Size() == 0 },
		5*time.Second, 10*time.Millisecond, "the sender is still connected")
}
