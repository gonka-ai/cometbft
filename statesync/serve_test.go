package statesync

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/p2p"
	p2pmocks "github.com/cometbft/cometbft/p2p/mocks"
	ssproto "github.com/cometbft/cometbft/proto/tendermint/statesync"
	proxymocks "github.com/cometbft/cometbft/proxy/mocks"
)

// queuePeer is a mock peer with the CanSend of *p2p.peer, which the Peer
// interface and its mock do not have.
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

func TestChunkRequestSkipsTheReadWhenTheSendQueueIsFull(t *testing.T) {
	conn := &proxymocks.AppConnSnapshot{}
	conn.On("LoadSnapshotChunk", mock.Anything, mock.Anything).
		Return(&abci.ResponseLoadSnapshotChunk{Chunk: []byte{1}}, nil)

	cfg := config.DefaultStateSyncConfig()
	r := NewReactor(*cfg, conn, nil, NopMetrics())
	require.NoError(t, r.Start())
	t.Cleanup(func() { require.NoError(t, r.Stop()) })

	base := &p2pmocks.Peer{}
	base.On("ID").Return(p2p.ID("id"))
	peer := &queuePeer{Peer: base}
	req := &ssproto.ChunkRequest{Height: 1, Format: 1, Index: 1}

	// Full queue: the chunk is not read from the app and nothing is sent.
	peer.canSend.Store(false)
	r.Receive(p2p.Envelope{ChannelID: ChunkChannel, Src: peer, Message: req})
	conn.AssertNumberOfCalls(t, "LoadSnapshotChunk", 0)
	require.Equal(t, int32(0), peer.trySends.Load())

	// Room in the queue: every request is served, with no pause between them.
	peer.canSend.Store(true)
	for i := 0; i < 4; i++ {
		r.Receive(p2p.Envelope{ChannelID: ChunkChannel, Src: peer, Message: req})
	}
	conn.AssertNumberOfCalls(t, "LoadSnapshotChunk", 4)
	require.Equal(t, int32(4), peer.trySends.Load())
}

// The chunk queue stays as large as it was: an honest node asks one peer for up
// to chunk_fetchers chunks at once, and more after a timeout.
func TestChunkChannelSendQueueIsNotSmallerThanTheFetchers(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	r := NewReactor(*cfg, &proxymocks.AppConnSnapshot{}, nil, NopMetrics())
	for _, ch := range r.GetChannels() {
		if ch.ID == ChunkChannel {
			require.Equal(t, 10, ch.SendQueueCapacity)
			require.GreaterOrEqual(t, ch.SendQueueCapacity, int(cfg.ChunkFetchers))
			return
		}
	}
	t.Fatal("no chunk channel")
}

// A snapshot with too many chunks made Receive call RejectPeer on a nil syncer
// when the node was not syncing.
func TestReceiveOversizedSnapshotWhenNotSyncing(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	r := NewReactor(*cfg, &proxymocks.AppConnSnapshot{}, nil, NopMetrics())
	require.NoError(t, r.Start())
	t.Cleanup(func() { require.NoError(t, r.Stop()) })

	peer := &p2pmocks.Peer{}
	peer.On("ID").Return(p2p.ID("id"))
	peer.On("IsRunning").Return(false)
	r.Switch = p2p.NewSwitch(config.DefaultP2PConfig(), nil)

	require.NotPanics(t, func() {
		r.Receive(p2p.Envelope{
			ChannelID: SnapshotChannel,
			Src:       peer,
			Message: &ssproto.SnapshotsResponse{
				Height: 1,
				Hash:   []byte{1},
				Chunks: cfg.MaxSnapshotChunks + 1,
			},
		})
	})
}
