package blocksync

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/p2p"
	p2pmocks "github.com/cometbft/cometbft/p2p/mocks"
	bcproto "github.com/cometbft/cometbft/proto/tendermint/blocksync"
)

// queuePeer adds CanSend / TrySend counters for respondToPeer tests.
type queuePeer struct {
	*p2pmocks.Peer
	canSend  atomic.Bool
	trySends atomic.Int32
}

func (p *queuePeer) CanSend(byte) bool { return p.canSend.Load() }

func (p *queuePeer) TrySend(p2p.Envelope) bool {
	p.trySends.Add(1)
	return true
}

func TestGetChannelsSendQueueCapacity(t *testing.T) {
	r := &Reactor{}
	chs := r.GetChannels()
	require.Len(t, chs, 1)
	require.Equal(t, blocksyncSendQueueCapacity, chs[0].SendQueueCapacity)
	require.Equal(t, 32, chs[0].SendQueueCapacity)
}

func TestRespondToPeerSkipsLoadWhenSendQueueFull(t *testing.T) {
	genDoc, privVals := genesisDocWithValsPowers([]int64{10})
	pair := newReactor(t, log.TestingLogger(), genDoc, privVals, 1)
	t.Cleanup(func() {
		if err := pair.reactor.Stop(); err != nil {
			t.Logf("stop reactor: %v", err)
		}
		if err := pair.app.Stop(); err != nil {
			t.Logf("stop app: %v", err)
		}
	})

	base := p2pmocks.NewPeer(t)
	base.On("ID").Return(p2p.ID("attacker")).Maybe()
	peer := &queuePeer{Peer: base}
	peer.canSend.Store(false)

	require.False(t, pair.reactor.Reactor.respondToPeer(
		&bcproto.BlockRequest{Height: 1}, peer,
	))
	require.Equal(t, int32(0), peer.trySends.Load(), "must not TrySend when CanSend is false")

	peer.canSend.Store(true)
	require.True(t, pair.reactor.Reactor.respondToPeer(
		&bcproto.BlockRequest{Height: 1}, peer,
	))
	require.Equal(t, int32(1), peer.trySends.Load(), "must TrySend BlockResponse when queue has room")
}
