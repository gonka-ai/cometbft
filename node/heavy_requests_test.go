package node

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/internal/test"
	"github.com/cometbft/cometbft/libs/log"
)

// Every in-process client calls ConfigureRPC; they must draw from one set of
// heavy request slots, or the limit multiplies. (The public RPC server has its
// own set, see TestPublicRPCAndLocalClientUseSeparateSlots.)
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

// Review finding: public RPC must not be able to take the slots the
// in-process client (Cosmos SDK gRPC/REST) needs, and vice versa.
func TestPublicRPCAndLocalClientUseSeparateSlots(t *testing.T) {
	config := test.ResetTestRoot("node_heavy_requests_split_test")
	defer os.RemoveAll(config.RootDir)
	config.RPC.MaxConcurrentHeavyRequests = 3

	n, err := DefaultNewNode(config, log.TestingLogger())
	require.NoError(t, err)
	local1, err := n.ConfigureRPC()
	require.NoError(t, err)
	public1, err := n.configurePublicRPC()
	require.NoError(t, err)
	local2, err := n.ConfigureRPC()
	require.NoError(t, err)
	public2, err := n.configurePublicRPC()
	require.NoError(t, err)

	require.NotNil(t, local1.HeavyRequests)
	require.NotNil(t, public1.HeavyRequests)
	require.NotSame(t, local1.HeavyRequests, public1.HeavyRequests)
	require.Same(t, local1.HeavyRequests, local2.HeavyRequests)
	require.Same(t, public1.HeavyRequests, public2.HeavyRequests)
}
