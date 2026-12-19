package blocksync

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMaxRecvMsgBytes(t *testing.T) {
	r := newFilterReactor(t, true)
	seedRequester(r, 2, "peer-a")

	asked := mockPeer("peer-a")
	other := mockPeer("peer-b")

	require.Equal(t, 0, r.MaxRecvMsgBytes(BlocksyncChannel, asked))
	require.Equal(t, unsolicitedBlocksyncMax, r.MaxRecvMsgBytes(BlocksyncChannel, other))
	require.Equal(t, 0, r.MaxRecvMsgBytes(0x01, other))

	require.NoError(t, r.pool.Stop())
	r.poolStoppedAt.Store(time.Now().UnixNano())
	require.Equal(t, 0, r.MaxRecvMsgBytes(BlocksyncChannel, other))

	r.poolStoppedAt.Store(time.Now().Add(-lateResponseGrace - time.Second).UnixNano())
	require.Equal(t, unsolicitedBlocksyncMax, r.MaxRecvMsgBytes(BlocksyncChannel, other))
}

// A node that never ran blocksync has no request out, so nothing large fits.
func TestMaxRecvMsgBytesBlocksyncDisabled(t *testing.T) {
	r := newFilterReactor(t, false)
	seedRequester(r, 2, "peer-a")

	require.Equal(t, unsolicitedBlocksyncMax, r.MaxRecvMsgBytes(BlocksyncChannel, mockPeer("peer-a")))
}
