package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	cfg "github.com/cometbft/cometbft/config"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
)

const mebibyte = 1 << 20

func budgetEnv(blockSize int, heights []int64) (*Environment, *fakeBlockStore) {
	store := &fakeBlockStore{blockSize: blockSize}
	env := &Environment{
		BlockIndexer: &fakeBlockIndexer{heights: heights},
		TxIndexer:    &fakeTxIndexer{heights: heights},
		BlockStore:   store,
		Config:       *cfg.DefaultRPCConfig(), // 32 MiB
	}
	return env, store
}

func TestBlockSearchPageBudget(t *testing.T) {
	ctx := &rpctypes.Context{}
	q := "block.height > 0"

	t.Run("over budget is refused before loading", func(t *testing.T) {
		env, store := budgetEnv(10*mebibyte, heightsRange(1, 100))
		perPage := 4 // 40 MiB
		_, err := env.BlockSearch(ctx, q, nil, &perPage, "")
		require.ErrorContains(t, err, "max_search_page_bytes")
		require.ErrorContains(t, err, "per_page")
		require.Empty(t, store.loaded())
	})
	t.Run("within budget is served", func(t *testing.T) {
		env, store := budgetEnv(10*mebibyte, heightsRange(1, 100))
		perPage := 3 // 30 MiB
		res, err := env.BlockSearch(ctx, q, nil, &perPage, "")
		require.NoError(t, err)
		require.Len(t, res.Blocks, 3)
		require.Equal(t, 100, res.TotalCount)
		require.Len(t, store.loaded(), 3)
	})
	t.Run("a single block over budget is still served", func(t *testing.T) {
		env, _ := budgetEnv(100*mebibyte, heightsRange(1, 100))
		perPage := 1
		res, err := env.BlockSearch(ctx, q, nil, &perPage, "")
		require.NoError(t, err)
		require.Len(t, res.Blocks, 1)
	})
	t.Run("0 disables the budget", func(t *testing.T) {
		env, _ := budgetEnv(10*mebibyte, heightsRange(1, 100))
		env.Config.MaxSearchPageBytes = 0
		perPage := 100
		res, err := env.BlockSearch(ctx, q, nil, &perPage, "")
		require.NoError(t, err)
		require.Len(t, res.Blocks, 100)
	})
	t.Run("last short page is measured by what it holds", func(t *testing.T) {
		env, _ := budgetEnv(10*mebibyte, heightsRange(1, 10))
		perPage, page := 4, 3 // 2 blocks on the last page
		res, err := env.BlockSearch(ctx, q, &page, &perPage, "asc")
		require.NoError(t, err)
		require.Len(t, res.Blocks, 2)
	})
}

func TestTxSearchProvePageBudget(t *testing.T) {
	ctx := &rpctypes.Context{}
	q := "tx.height > 0"

	t.Run("prove over budget is refused before loading", func(t *testing.T) {
		env, store := budgetEnv(10*mebibyte, heightsRange(1, 100))
		perPage := 4
		_, err := env.TxSearch(ctx, q, true, nil, &perPage, "")
		require.ErrorContains(t, err, "max_search_page_bytes")
		require.Empty(t, store.loaded())
	})
	t.Run("without prove no blocks are loaded and no budget applies", func(t *testing.T) {
		env, store := budgetEnv(10*mebibyte, heightsRange(1, 100))
		perPage := 100
		res, err := env.TxSearch(ctx, q, false, nil, &perPage, "")
		require.NoError(t, err)
		require.Len(t, res.Txs, 100)
		require.Empty(t, store.loaded())
	})
	t.Run("many txs in one block count the block once", func(t *testing.T) {
		heights := make([]int64, 50)
		for i := range heights {
			heights[i] = 7
		}
		env, _ := budgetEnv(20*mebibyte, heights)
		perPage := 50
		res, err := env.TxSearch(ctx, q, true, nil, &perPage, "")
		require.NoError(t, err)
		require.Len(t, res.Txs, 50)
	})
	t.Run("within budget is served with proofs", func(t *testing.T) {
		env, _ := budgetEnv(10*mebibyte, heightsRange(1, 100))
		perPage := 3
		res, err := env.TxSearch(ctx, q, true, nil, &perPage, "")
		require.NoError(t, err)
		require.Len(t, res.Txs, 3)
		require.NotEmpty(t, res.Txs[0].Proof.Proof.Aunts)
	})
}

func TestBlockSearchQueryLength(t *testing.T) {
	env, _ := budgetEnv(1, heightsRange(1, 3))
	long := "block.height > 0 AND " + strings.Repeat("a", maxQueryLength)
	_, err := env.BlockSearch(&rpctypes.Context{}, long, nil, nil, "")
	require.ErrorContains(t, err, "maximum query length exceeded")

	_, err = env.BlockSearch(&rpctypes.Context{}, "block.height > 0", nil, nil, "")
	require.NoError(t, err)
}
