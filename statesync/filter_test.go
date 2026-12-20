package statesync

import (
	"testing"

	"github.com/cosmos/gogoproto/proto"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/p2p"
	ssproto "github.com/cometbft/cometbft/proto/tendermint/statesync"
	proxymocks "github.com/cometbft/cometbft/proxy/mocks"
)

// wireBytes encodes a statesync message the way a peer puts it on the wire.
func wireBytes(t *testing.T, msg p2p.Wrapper) []byte {
	t.Helper()
	bz, err := proto.Marshal(msg.Wrap())
	require.NoError(t, err)
	return bz
}

func newFilterReactor() *Reactor {
	cfg := config.DefaultStateSyncConfig()
	return NewReactor(*cfg, &proxymocks.AppConnSnapshot{}, nil, NopMetrics())
}

func TestFilterDisconnectsForAResponseWhenTheNodeNeverSynced(t *testing.T) {
	r := newFilterReactor()

	chunk := wireBytes(t, &ssproto.ChunkResponse{Height: 1, Format: 1, Index: 1, Chunk: make([]byte, 16)})
	snapshot := wireBytes(t, &ssproto.SnapshotsResponse{Height: 1, Format: 1, Chunks: 1, Hash: []byte{1}})
	err := r.FilterMsgBytes(ChunkChannel, nil, chunk)
	require.ErrorIs(t, err, errUnsolicitedStateSync)
	require.NotErrorIs(t, err, p2p.ErrDropMsg)
	require.ErrorIs(t, r.FilterMsgBytes(SnapshotChannel, nil, snapshot), errUnsolicitedStateSync)

	// Requests are what a serving node gets. They always pass.
	require.NoError(t, r.FilterMsgBytes(SnapshotChannel, nil, wireBytes(t, &ssproto.SnapshotsRequest{})))
	require.NoError(t, r.FilterMsgBytes(ChunkChannel, nil, wireBytes(t, &ssproto.ChunkRequest{Height: 1, Format: 1, Index: 1})))
}

// A response that comes after the sync has ended is dropped and its sender
// stays, however late it is: it may answer a request of that sync.
func TestFilterDropsALateResponseAndKeepsThePeer(t *testing.T) {
	r := newFilterReactor()
	r.mtx.Lock()
	r.synced = true // what Sync sets; the syncer is nil again once it returns
	r.mtx.Unlock()

	chunk := wireBytes(t, &ssproto.ChunkResponse{Height: 1, Format: 1, Index: 1, Chunk: make([]byte, 16)})
	snapshot := wireBytes(t, &ssproto.SnapshotsResponse{Height: 1, Format: 1, Chunks: 1, Hash: []byte{1}})
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, nil, chunk), p2p.ErrDropMsg)
	require.ErrorIs(t, r.FilterMsgBytes(SnapshotChannel, nil, snapshot), p2p.ErrDropMsg)
	require.NoError(t, r.FilterMsgBytes(ChunkChannel, nil, wireBytes(t, &ssproto.ChunkRequest{Height: 1, Format: 1, Index: 1})))
}

func TestFilterTakesAChunkOnlyFromThePeerThatWasAsked(t *testing.T) {
	r := newFilterReactor()
	cfg := config.DefaultStateSyncConfig()
	r.syncer = newSyncer(*cfg, log.NewNopLogger(), nil, nil, nil, t.TempDir())
	r.synced = true
	key := (&snapshot{Height: 1, Format: 1, Chunks: 10, Hash: []byte{1}}).Key()
	r.syncer.trackRequests(key)
	r.syncer.noteAsked(key, 1, "asked")
	r.syncer.noteAsked(key, 2, "rejected")
	r.syncer.snapshots.RejectPeer("rejected")

	chunk := func(index uint32) []byte {
		return wireBytes(t, &ssproto.ChunkResponse{Height: 1, Format: 1, Index: index, Chunk: []byte{1}})
	}
	require.NoError(t, r.FilterMsgBytes(ChunkChannel, simplePeer("asked"), chunk(1)))
	// The right peer, a chunk it was not asked for.
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, simplePeer("asked"), chunk(9)), p2p.ErrDropMsg)
	// The right chunk, a peer that was not asked for it.
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, simplePeer("other"), chunk(1)), p2p.ErrDropMsg)
	// A peer that was asked and then rejected by the app.
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, simplePeer("rejected"), chunk(2)), p2p.ErrDropMsg)

	// A snapshot may be offered by any peer while a sync runs.
	snapshot := wireBytes(t, &ssproto.SnapshotsResponse{Height: 1, Format: 1, Chunks: 1, Hash: []byte{1}})
	require.NoError(t, r.FilterMsgBytes(SnapshotChannel, simplePeer("other"), snapshot))
}

func TestFilterRefusesAMessageOfTheWrongShape(t *testing.T) {
	r := newFilterReactor()
	r.synced = true

	request := wireBytes(t, &ssproto.ChunkRequest{Height: 1, Format: 1, Index: 1})
	response := wireBytes(t, &ssproto.ChunkResponse{Height: 1, Format: 1, Index: 1, Chunk: []byte{1}})

	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, nil, nil), errBadStateSyncMsg)
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, nil, []byte{0x08, 0x01}), errBadStateSyncMsg)       // a varint, not a message
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, nil, []byte{0x1a, 0x05, 0x08}), errBadStateSyncMsg) // length past the end

	// A member of the other channel.
	require.ErrorIs(t, r.FilterMsgBytes(SnapshotChannel, nil, request), errStateSyncChannel)
	require.ErrorIs(t, r.FilterMsgBytes(SnapshotChannel, nil, response), errStateSyncChannel)
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, nil, wireBytes(t, &ssproto.SnapshotsRequest{})), errStateSyncChannel)

	// A request followed by a response. The decoder would keep the response.
	both := append(append([]byte{}, request...), response...)
	decoded := &ssproto.Message{}
	require.NoError(t, proto.Unmarshal(both, decoded))
	require.NotNil(t, decoded.GetChunkResponse(), "the decoder keeps the last member")
	require.ErrorIs(t, r.FilterMsgBytes(ChunkChannel, nil, both), errBadStateSyncMsg)
}

func TestChunkResponseIndexUsesTheLastValue(t *testing.T) {
	// field 3 = 1, then field 3 = 9. Protobuf keeps the last value.
	index, err := chunkResponseIndex([]byte{0x18, 0x01, 0x18, 0x09})
	require.NoError(t, err)
	require.Equal(t, uint32(9), index)

	index, err = chunkResponseIndex(nil)
	require.NoError(t, err)
	require.Equal(t, uint32(0), index)

	// The index the filter reads is the index the decoder gives Receive.
	bz, err := proto.Marshal(&ssproto.ChunkResponse{Height: 7, Format: 2, Index: 300, Chunk: []byte{1, 2, 3}})
	require.NoError(t, err)
	index, err = chunkResponseIndex(bz)
	require.NoError(t, err)
	require.Equal(t, uint32(300), index)
}
