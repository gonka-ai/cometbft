package node

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/internal/test"
	"github.com/cometbft/cometbft/libs/log"
)

// The HTTP server and every local client call ConfigureRPC; they must draw
// from one set of heavy request slots, or the limit multiplies.
func TestRPCEnvironmentsShareHeavyRequestLimiter(t *testing.T) {
	config := test.ResetTestRoot("node_heavy_requests_test")
	defer os.RemoveAll(config.RootDir)
	config.RPC.MaxConcurrentHeavyRequests = 5

	n, err := DefaultNewNode(config, log.TestingLogger())
	require.NoError(t, err)
	a, err := n.ConfigureRPC()
	require.NoError(t, err)
	b, err := n.ConfigureRPC()
	require.NoError(t, err)
	require.NotNil(t, a.HeavyRequests)
	require.Same(t, a.HeavyRequests, b.HeavyRequests)

	config0 := test.ResetTestRoot("node_heavy_requests_off_test")
	defer os.RemoveAll(config0.RootDir)
	config0.RPC.MaxConcurrentHeavyRequests = 0
	n0, err := DefaultNewNode(config0, log.TestingLogger())
	require.NoError(t, err)
	env0, err := n0.ConfigureRPC()
	require.NoError(t, err)
	require.Nil(t, env0.HeavyRequests)
}
