package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
)

type ctxKey struct{}

func TestSearchUsesCallerContext(t *testing.T) {
	ctx := context.WithValue(context.Background(), ctxKey{}, "caller")
	bi := &fakeBlockIndexer{heights: []int64{1}}
	ti := &fakeTxIndexer{heights: []int64{1}}
	env := &Environment{BlockIndexer: bi, TxIndexer: ti, BlockStore: &fakeBlockStore{}}

	_, err := env.BlockSearch(&rpctypes.Context{Ctx: ctx}, "block.height > 0", nil, nil, "")
	require.NoError(t, err)
	require.Equal(t, "caller", bi.ctx.Value(ctxKey{}))

	_, err = env.TxSearch(&rpctypes.Context{Ctx: ctx}, "tx.height > 0", false, nil, nil, "")
	require.NoError(t, err)
	require.Equal(t, "caller", ti.ctx.Value(ctxKey{}))
}

func TestBlockSearchStopsLoadingBlocksWhenContextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &fakeBlockStore{onLoad: func(int64) { cancel() }}
	env := &Environment{BlockIndexer: &fakeBlockIndexer{heights: heightsRange(1, 50)}, BlockStore: store}

	perPage := 50
	res, err := env.BlockSearch(&rpctypes.Context{Ctx: ctx}, "block.height > 0", nil, &perPage, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, res)
	require.Len(t, store.loaded(), 1, "kept loading blocks for a cancelled request")
}

func TestTxSearchProveStopsLoadingBlocksWhenContextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &fakeBlockStore{onLoad: func(int64) { cancel() }}
	env := &Environment{TxIndexer: &fakeTxIndexer{heights: heightsRange(1, 50)}, BlockStore: store}

	perPage := 50
	res, err := env.TxSearch(&rpctypes.Context{Ctx: ctx}, "tx.height > 0", true, nil, &perPage, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, res)
	require.Len(t, store.loaded(), 1, "kept loading blocks for a cancelled request")
}

func TestSearchWithLiveContextIsUnchanged(t *testing.T) {
	store := &fakeBlockStore{}
	env := &Environment{
		BlockIndexer: &fakeBlockIndexer{heights: heightsRange(1, 5)},
		TxIndexer:    &fakeTxIndexer{heights: heightsRange(1, 5)},
		BlockStore:   store,
	}
	bres, err := env.BlockSearch(&rpctypes.Context{}, "block.height > 0", nil, nil, "asc")
	require.NoError(t, err)
	require.Len(t, bres.Blocks, 5)
	require.Equal(t, 5, bres.TotalCount)

	tres, err := env.TxSearch(&rpctypes.Context{}, "tx.height > 0", true, nil, nil, "")
	require.NoError(t, err)
	require.Len(t, tres.Txs, 5)
	require.NotEmpty(t, tres.Txs[0].Proof.Proof.Aunts)
}
