package core

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	db "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	cfg "github.com/cometbft/cometbft/config"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/state/txindex"
	"github.com/cometbft/cometbft/state/txindex/kv"
	"github.com/cometbft/cometbft/types"
)

// searchOnly hides SearchPositions, forcing the pre-existing Search path.
type searchOnly struct{ txindex.TxIndexer }

// countingIndex counts Get calls (TxResult decodes) and keeps SearchPositions.
type countingIndex struct {
	*kv.TxIndex
	gets atomic.Int64
}

func (c *countingIndex) Get(hash []byte) (*abci.TxResult, error) {
	c.gets.Add(1)
	return c.TxIndex.Get(hash)
}

func buildTxSearchIndex(t *testing.T, heights, perBlock int) *kv.TxIndex {
	t.Helper()
	idx := kv.NewTxIndex(db.NewMemDB())
	for h := 1; h <= heights; h++ {
		b := txindex.NewBatch(int64(perBlock))
		for i := 0; i < perBlock; i++ {
			recipient := []string{"bob", "alice", "carol"}[(h+i)%3]
			require.NoError(t, b.Add(&abci.TxResult{
				Height: int64(h), Index: uint32(i), Tx: types.Tx(fmt.Sprintf("tx-%d-%d", h, i)),
				Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
					{Key: "recipient", Value: recipient, Index: true},
					{Key: "amount", Value: fmt.Sprint((h * i) % 97), Index: true},
				}}}},
			}))
		}
		require.NoError(t, idx.AddBatch(b))
	}
	return idx
}

func TestTxSearchPagedEqualsSearchPath(t *testing.T) {
	idx := buildTxSearchIndex(t, 40, 7)
	conf := *cfg.DefaultRPCConfig()
	paged := &Environment{TxIndexer: idx, Config: conf, BlockStore: &fakeBlockStore{}}
	legacy := &Environment{TxIndexer: searchOnly{idx}, Config: conf, BlockStore: &fakeBlockStore{}}
	ctx := &rpctypes.Context{}

	queries := []string{
		"tx.height > 0", "transfer.recipient = 'bob'", "transfer.amount > 50",
		"transfer.recipient = 'alice' AND tx.height >= 10 AND tx.height <= 30",
		"transfer.recipient CONTAINS 'o'", "transfer.amount EXISTS", "tx.height = 17",
		"transfer.recipient = 'nobody'",
	}
	compared := 0
	for _, q := range queries {
		for _, order := range []string{"", "asc", "desc"} {
			for _, perPage := range []int{1, 3, 30, 100} {
				for page := 1; page <= 12; page++ {
					pp, pg := perPage, page
					want, wantErr := legacy.TxSearch(ctx, q, false, &pg, &pp, order)
					got, gotErr := paged.TxSearch(ctx, q, false, &pg, &pp, order)
					if wantErr != nil {
						require.EqualError(t, gotErr, wantErr.Error(), "%s %s %d/%d", q, order, page, perPage)
						continue
					}
					require.NoError(t, gotErr)
					wj, _ := json.Marshal(want)
					gj, _ := json.Marshal(got)
					require.JSONEq(t, string(wj), string(gj), "%s %s page %d per_page %d", q, order, page, perPage)
					compared++
				}
			}
		}
	}
	require.Greater(t, compared, 300)

	_, err := paged.TxSearch(ctx, "tx.height > 0", false, nil, nil, "sideways")
	require.EqualError(t, err, "expected order_by to be either `asc` or `desc` or empty")
}

func TestTxSearchDecodesOnlyThePage(t *testing.T) {
	idx := &countingIndex{TxIndex: buildTxSearchIndex(t, 100, 10)} // 1000 matches
	env := &Environment{TxIndexer: idx, Config: *cfg.DefaultRPCConfig(), BlockStore: &fakeBlockStore{}}
	page, perPage := 7, 5
	res, err := env.TxSearch(&rpctypes.Context{}, "tx.height > 0", false, &page, &perPage, "desc")
	require.NoError(t, err)
	require.Equal(t, 1000, res.TotalCount)
	require.Len(t, res.Txs, 5)
	require.Equal(t, int64(5), idx.gets.Load(), "decoded more than the page")
	require.Equal(t, int64(97), res.Txs[0].Height) // desc: 100*10 → page 7 starts at #31 = height 97 index 9
	require.Equal(t, uint32(9), res.Txs[0].Index)
}

func TestTxSearchMatchBudget(t *testing.T) {
	idx := buildTxSearchIndex(t, 30, 5) // 150 txs
	conf := *cfg.DefaultRPCConfig()
	conf.MaxTxSearchMatches = 100
	env := &Environment{TxIndexer: idx, Config: conf, BlockStore: &fakeBlockStore{}}
	ctx := &rpctypes.Context{}

	_, err := env.TxSearch(ctx, "tx.height > 0", false, nil, nil, "")
	require.ErrorIs(t, err, kv.ErrTooManyMatches)
	require.True(t, strings.Contains(err.Error(), "rpc.max_tx_search_matches"), err)

	res, err := env.TxSearch(ctx, "tx.height >= 1 AND tx.height <= 10", false, nil, nil, "")
	require.NoError(t, err)
	require.Equal(t, 50, res.TotalCount)

	env.Config.MaxTxSearchMatches = 0
	res, err = env.TxSearch(ctx, "tx.height > 0", false, nil, nil, "")
	require.NoError(t, err)
	require.Equal(t, 150, res.TotalCount)
}

func TestTxSearchPagedWithProveAndBudget(t *testing.T) {
	idx := buildTxSearchIndex(t, 30, 2)
	env := &Environment{TxIndexer: idx, Config: *cfg.DefaultRPCConfig(), BlockStore: &fakeBlockStore{blockSize: 10 << 20}}
	perPage := 3 // 3 txs over 2 blocks = 20 MiB, within 32 MiB
	res, err := env.TxSearch(&rpctypes.Context{}, "tx.height > 0", true, nil, &perPage, "asc")
	require.NoError(t, err)
	require.Len(t, res.Txs, 3)
	perPage = 8 // 4 blocks = 40 MiB
	_, err = env.TxSearch(&rpctypes.Context{}, "tx.height > 0", true, nil, &perPage, "asc")
	require.ErrorContains(t, err, "max_search_page_bytes")
}

// missingResult returns positions for txs whose stored result is gone.
type missingResult struct{ *kv.TxIndex }

func (missingResult) Get([]byte) (*abci.TxResult, error) { return nil, nil }

func TestTxSearchPositionWithoutResultIsAnError(t *testing.T) {
	env := &Environment{TxIndexer: missingResult{buildTxSearchIndex(t, 2, 1)}, Config: *cfg.DefaultRPCConfig()}
	_, err := env.TxSearch(&rpctypes.Context{}, "tx.height > 0", false, nil, nil, "")
	require.ErrorContains(t, err, "is indexed but its result is missing")
}

func TestTxSearchOrder(t *testing.T) {
	idx := buildTxSearchIndex(t, 5, 4)
	for _, legacy := range []bool{false, true} {
		var ti txindex.TxIndexer = idx
		if legacy {
			ti = searchOnly{idx}
		}
		env := &Environment{TxIndexer: ti, Config: *cfg.DefaultRPCConfig()}
		perPage := 100
		for order, wantDesc := range map[string]bool{"": false, "asc": false, "desc": true} {
			res, err := env.TxSearch(&rpctypes.Context{}, "tx.height > 0", false, nil, &perPage, order)
			require.NoError(t, err)
			require.Len(t, res.Txs, 20)
			for i := 1; i < len(res.Txs); i++ {
				a, b := res.Txs[i-1], res.Txs[i]
				before := a.Height < b.Height || (a.Height == b.Height && a.Index < b.Index)
				require.Equal(t, !wantDesc, before, "legacy=%v order=%q at %d: %d/%d then %d/%d",
					legacy, order, i, a.Height, a.Index, b.Height, b.Index)
			}
		}
	}
}

// v0.38.21 checked order_by after the search, so a failing query reported its
// own error even with a bad order_by.
func TestTxSearchQueryErrorBeforeOrderByError(t *testing.T) {
	env := &Environment{TxIndexer: buildTxSearchIndex(t, 2, 1), Config: *cfg.DefaultRPCConfig()}
	_, err := env.TxSearch(&rpctypes.Context{}, "tx.hash = 'ZZ'", false, nil, nil, "sideways")
	require.ErrorContains(t, err, "error during searching for a hash in the query")

	_, err = env.TxSearch(&rpctypes.Context{}, "tx.height > 0", false, nil, nil, "sideways")
	require.ErrorContains(t, err, "expected order_by to be either `asc` or `desc` or empty")
}
