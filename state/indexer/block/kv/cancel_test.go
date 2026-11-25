package kv

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	db "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/types"
)

type cancelAfterCtx struct {
	context.Context
	after int32
	polls atomic.Int32
}

var closedCh = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func (c *cancelAfterCtx) Done() <-chan struct{} {
	if c.polls.Add(1) > c.after {
		return closedCh
	}
	return nil
}

func (c *cancelAfterCtx) Err() error {
	if c.polls.Load() > c.after {
		return context.Canceled
	}
	return nil
}

func TestBlockSearchCancelledMidwayReturnsError(t *testing.T) {
	idx := New(db.NewPrefixDB(db.NewMemDB(), []byte("block_events")))
	for h := int64(1); h <= 200; h++ {
		require.NoError(t, idx.Index(types.EventDataNewBlockEvents{
			Height: h,
			Events: []abci.Event{{Type: "begin_event", Attributes: []abci.EventAttribute{
				{Key: "proposer", Value: "FCAA001", Index: true},
			}}},
		}))
	}
	for _, q := range []string{"begin_event.proposer = 'FCAA001'", "block.height > 0", "begin_event.proposer = 'FCAA001' AND block.height > 10"} {
		t.Run(q, func(t *testing.T) {
			all, err := idx.Search(context.Background(), query.MustCompile(q))
			require.NoError(t, err)
			require.NotEmpty(t, all)

			cancelled := 0
			for _, after := range []int32{0, 1, 5, 50, 150} {
				res, err := idx.Search(&cancelAfterCtx{Context: context.Background(), after: after}, query.MustCompile(q))
				if err == nil {
					require.Len(t, res, len(all), "after=%d: truncated result without an error", after)
					continue
				}
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, res)
				cancelled++
			}
			require.GreaterOrEqual(t, cancelled, 3, "cancel points never hit")
		})
	}
}
