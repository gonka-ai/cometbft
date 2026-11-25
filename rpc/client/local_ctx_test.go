package client_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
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

	// Calls that do not search are not affected by a live context.
	_, err = c.Status(context.Background())
	require.NoError(t, err)
}
