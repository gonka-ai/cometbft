package core

import (
	"context"
	"errors"
	"fmt"
	"sort"

	abci "github.com/cometbft/cometbft/abci/types"
	cmtmath "github.com/cometbft/cometbft/libs/math"
	cmtquery "github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/state/txindex/kv"
)

// txPositionSearcher is implemented by indexers that can return the positions
// of matched transactions without decoding them (kv.TxIndex).
type txPositionSearcher interface {
	SearchPositions(ctx context.Context, q *cmtquery.Query, maxMatches int) ([]kv.TxPosition, error)
}

var errOrderBy = errors.New("expected order_by to be either `asc` or `desc` or empty")

// searchTxPage returns one page of tx_search results, ordered by (height,
// index), and the total number of matches. With a position-aware indexer only
// the page is decoded and the number of matches is bounded by
// rpc.max_tx_search_matches; other indexers go through Search as before.
func (env *Environment) searchTxPage(
	ctx context.Context,
	q *cmtquery.Query,
	orderBy string,
	pagePtr, perPagePtr *int,
) ([]*abci.TxResult, int, error) {
	// order_by is checked after the search, as before, so a query that fails
	// reports its own error first.
	var desc bool
	checkOrder := func() error {
		switch orderBy {
		case "desc":
			desc = true
		case "asc", "":
		default:
			return errOrderBy
		}
		return nil
	}
	less := func(hi, hj int64, ii, ij uint32) bool {
		if hi == hj {
			if desc {
				return ii > ij
			}
			return ii < ij
		}
		if desc {
			return hi > hj
		}
		return hi < hj
	}
	pageBounds := func(total int) (int, int, error) {
		perPage := env.validatePerPage(perPagePtr)
		page, err := validatePage(pagePtr, perPage, total)
		if err != nil {
			return 0, 0, err
		}
		skip := validateSkipCount(page, perPage)
		return skip, skip + cmtmath.MinInt(perPage, total-skip), nil
	}

	if ps, ok := env.TxIndexer.(txPositionSearcher); ok {
		positions, err := ps.SearchPositions(ctx, q, env.Config.MaxTxSearchMatches)
		if err != nil {
			return nil, 0, err
		}
		if err := checkOrder(); err != nil {
			return nil, 0, err
		}
		sort.Slice(positions, func(i, j int) bool {
			return less(positions[i].Height, positions[j].Height, positions[i].Index, positions[j].Index)
		})
		from, to, err := pageBounds(len(positions))
		if err != nil {
			return nil, 0, err
		}
		page := make([]*abci.TxResult, 0, to-from)
		for _, p := range positions[from:to] {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			r, err := env.TxIndexer.Get(p.Hash)
			if err != nil {
				return nil, 0, err
			}
			if r == nil {
				return nil, 0, fmt.Errorf("tx (%X) is indexed but its result is missing", p.Hash)
			}
			page = append(page, r)
		}
		return page, len(positions), nil
	}

	results, err := env.TxIndexer.Search(ctx, q)
	if err != nil {
		return nil, 0, err
	}
	if err := checkOrder(); err != nil {
		return nil, 0, err
	}
	sort.Slice(results, func(i, j int) bool {
		return less(results[i].Height, results[j].Height, results[i].Index, results[j].Index)
	})
	from, to, err := pageBounds(len(results))
	if err != nil {
		return nil, 0, err
	}
	return results[from:to], len(results), nil
}
