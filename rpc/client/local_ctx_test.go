package client_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/types"
)

// The local client is what an in-process app (Cosmos SDK gRPC/REST) uses; a
// cancelled caller must stop the search instead of running it to the end.
func TestLocalClientHonoursCallerContext(t *testing.T) {
	c := getLocalClient()

	_, err := c.TxSearch(context.Background(), "tx.height > 0", false, nil, nil, "asc")
	require.NoError(t, err)
	_, err = c.BlockSearch(context.Background(), "block.height > 0", nil, nil, "asc")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = c.TxSearch(ctx, "tx.height > 0", false, nil, nil, "asc")
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.BlockSearch(ctx, "block.height > 0", nil, nil, "asc")
	require.ErrorIs(t, err, context.Canceled)

	// Every other method ignores the caller's context, as in v0.38.21. Review
	// finding: a broadcast with an expired context reported an error for a tx
	// that CheckTx had already let into the mempool.
	_, err = c.Status(ctx)
	require.NoError(t, err)
	syncTx := types.Tx(fmt.Sprintf("local-ctx-sync=%d", time.Now().UnixNano()))
	res, err := c.BroadcastTxSync(ctx, syncTx)
	require.NoError(t, err)
	require.Zero(t, res.Code)
	// Let it commit first: other tests in this package expect one tx per block.
	require.Eventually(t, func() bool {
		_, err := c.Tx(context.Background(), syncTx.Hash(), false)
		return err == nil
	}, 10*time.Second, 20*time.Millisecond)
	commit, err := c.BroadcastTxCommit(ctx, types.Tx(fmt.Sprintf("local-ctx-commit=%d", time.Now().UnixNano())))
	require.NoError(t, err)
	require.Zero(t, commit.CheckTx.Code)
}
