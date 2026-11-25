package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/cometbft/cometbft/libs/pubsub/query"
)

// TxPosition locates a matched transaction by its height and index in the
// block, read from the index keys, so results can be ordered and paged before
// any TxResult is decoded.
type TxPosition struct {
	Height int64
	Index  uint32
	Hash   []byte
}

// ErrTooManyMatches is returned by SearchPositions when a condition of the
// query matches more index entries than allowed.
var ErrTooManyMatches = errors.New("query matches too many transactions")

// scanState collects positions during a search and enforces the match budget.
// A nil *scanState does nothing, which keeps Search's behaviour unchanged.
type scanState struct {
	positions  map[string]TxPosition // by tx hash
	maxMatches int                   // 0 = no limit
	exceeded   bool
}

func (st *scanState) record(key, hash []byte, matched int) {
	if st == nil {
		return
	}
	if st.maxMatches > 0 && matched > st.maxMatches {
		st.exceeded = true
		return
	}
	height, err := extractHeightFromKey(key)
	if err != nil {
		return
	}
	index, err := extractIndexFromKey(key)
	if err != nil {
		return
	}
	// A hash indexed at more than one height (a re-included tx) keeps its
	// latest position, the one Get returns for a successful re-inclusion.
	if p, ok := st.positions[string(hash)]; ok && (p.Height > height || (p.Height == height && p.Index >= index)) {
		return
	}
	st.positions[string(hash)] = TxPosition{Height: height, Index: index, Hash: hash}
}

func (st *scanState) stop() bool { return st != nil && st.exceeded }

func (st *scanState) err() error {
	return fmt.Errorf("%w: more than %d (rpc.max_tx_search_matches); narrow the query, e.g. with tx.height bounds",
		ErrTooManyMatches, st.maxMatches)
}

// extractIndexFromKey returns the tx index in the block from an event or
// height key: <tag>/<value>/<height>/<index>[$es$<seq>].
func extractIndexFromKey(key []byte) (uint32, error) {
	pos := bytes.LastIndexByte(key, tagKeySeparatorRune)
	if pos == -1 {
		return 0, errors.New("separator not found")
	}
	last := key[pos+1:]
	if i := bytes.Index(last, []byte(eventSeqSeparator)); i >= 0 {
		last = last[:i]
	}
	index, err := strconv.ParseUint(string(last), 10, 32)
	if err != nil {
		return 0, err
	}
	return uint32(index), nil
}

// SearchPositions runs the same matching as Search but returns only the
// positions of the matched transactions, without decoding them. Callers
// order and page the positions, then Get only the page. A condition that
// matches more than maxMatches index entries (0 = no limit) fails with
// ErrTooManyMatches instead of building an unbounded result.
func (txi *TxIndex) SearchPositions(ctx context.Context, q *query.Query, maxMatches int) ([]TxPosition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	hash, ok, err := lookForHash(q.Syntax())
	if err != nil {
		return nil, fmt.Errorf("error during searching for a hash in the query: %w", err)
	} else if ok {
		res, err := txi.Get(hash)
		switch {
		case err != nil:
			return nil, fmt.Errorf("error while retrieving the result: %w", err)
		case res == nil:
			return []TxPosition{}, nil
		default:
			return []TxPosition{{Height: res.Height, Index: res.Index, Hash: hash}}, nil
		}
	}

	st := &scanState{positions: make(map[string]TxPosition), maxMatches: maxMatches}
	filteredHashes, err := txi.filter(ctx, q, st)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	out := make([]TxPosition, 0, len(filteredHashes))
	seen := make(map[string]struct{}, len(filteredHashes))
	for _, h := range filteredHashes {
		if _, dup := seen[string(h)]; dup {
			continue
		}
		seen[string(h)] = struct{}{}
		p, ok := st.positions[string(h)]
		if !ok { // key without a parsable position (not written by this indexer): decode it
			res, err := txi.Get(h)
			if err != nil {
				return nil, fmt.Errorf("failed to get Tx{%X}: %w", h, err)
			}
			if res == nil {
				continue
			}
			p = TxPosition{Height: res.Height, Index: res.Index, Hash: h}
		}
		out = append(out, p)
	}
	return out, nil
}
