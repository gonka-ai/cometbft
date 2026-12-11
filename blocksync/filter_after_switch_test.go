package blocksync

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/p2p"
	bcproto "github.com/cometbft/cometbft/proto/tendermint/blocksync"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
)

func emptyTxsResponse(t *testing.T, n int) []byte {
	t.Helper()
	msg := &bcproto.Message{Sum: &bcproto.Message_BlockResponse{
		BlockResponse: &bcproto.BlockResponse{Block: &cmtproto.Block{Data: cmtproto.Data{Txs: make([][]byte, n)}}},
	}}
	bz, err := msg.Marshal()
	require.NoError(t, err)
	return bz
}

func TestFilterMsgBytesAfterSwitchNeverDecodes(t *testing.T) {
	bz := emptyTxsResponse(t, 1000)

	r := newFilterReactor(t)
	seedRequester(r, 1, "asked")
	r.poolStoppedAt.Store(time.Now().UnixNano())
	require.NoError(t, r.pool.Stop())

	// Within the grace period: dropped, peer kept, for asked and unasked alike.
	for _, id := range []p2p.ID{"asked", "stranger"} {
		err := r.FilterMsgBytes(BlocksyncChannel, mockPeer(id), bz)
		require.ErrorIs(t, err, p2p.ErrDropMsg, id)
	}

	// After the grace period: rejected, peer disconnected.
	r.poolStoppedAt.Store(time.Now().Add(-lateResponseGrace - time.Second).UnixNano())
	for _, id := range []p2p.ID{"asked", "stranger"} {
		err := r.FilterMsgBytes(BlocksyncChannel, mockPeer(id), bz)
		require.Error(t, err, id)
		require.NotErrorIs(t, err, p2p.ErrDropMsg, id)
	}

	// Other blocksync messages are unaffected.
	req, err := (&bcproto.Message{Sum: &bcproto.Message_BlockRequest{BlockRequest: &bcproto.BlockRequest{Height: 1}}}).Marshal()
	require.NoError(t, err)
	require.NoError(t, r.FilterMsgBytes(BlocksyncChannel, mockPeer("stranger"), req))
}
