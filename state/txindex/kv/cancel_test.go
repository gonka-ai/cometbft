package kv

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	db "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/types"
)

// cancelAfterCtx reports Done after `after` polls, like a client that
// disconnects in the middle of a search.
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

func TestTxSearchCancelledMidwayReturnsError(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	for h := int64(1); h <= 200; h++ {
		require.NoError(t, txi.Index(&abci.TxResult{
			Height: h,
			Tx:     types.Tx(fmt.Sprintf("tx-%d", h)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true},
			}}}},
		}))
	}
	for _, q := range []string{"transfer.recipient = 'bob'", "tx.height > 0", "transfer.recipient = 'bob' AND tx.height > 10"} {
		t.Run(q, func(t *testing.T) {
			all, err := txi.Search(context.Background(), query.MustCompile(q))
			require.NoError(t, err)
			require.NotEmpty(t, all)

			cancelled := 0
			for _, after := range []int32{0, 1, 5, 50, 150} {
				res, err := txi.Search(&cancelAfterCtx{Context: context.Background(), after: after}, query.MustCompile(q))
				if err == nil {
					// Only acceptable if the search finished before the cancel.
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
