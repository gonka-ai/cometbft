package kv

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cometbft/cometbft/libs/pubsub/query"
)

// TxPosition locates a matched transaction by its height and index in the
// block, so results can be ordered and paged before any TxResult is decoded.
type TxPosition struct {
	Height int64
	Index  uint32
	Hash   []byte
}

// ErrTooManyMatches is returned by SearchPositions when every condition of the
// query matches more index entries than allowed.
var ErrTooManyMatches = errors.New("query matches too many transactions")

// scanState enforces the match budget during a search. A nil *scanState does
// nothing, which keeps Search's behaviour unchanged.
type scanState struct {
	maxMatches int // 0 = no limit
	exceeded   bool
}

func (st *scanState) record(matched int) {
	if st != nil && st.maxMatches > 0 && matched > st.maxMatches {
		st.exceeded = true
	}
}

func (st *scanState) stop() bool { return st != nil && st.exceeded }

func (st *scanState) err() error {
	return fmt.Errorf("%w: every condition matches more than %d index entries (rpc.max_tx_search_matches); "+
		"narrow the query, e.g. with tx.height bounds", ErrTooManyMatches, st.maxMatches)
}

// storedPosition reads the height and index of the TxResult stored for hash
// (fields 1 and 2 of its protobuf encoding) without decoding the rest. It is
// the position Search orders by: the one Get returns, which for tx bytes
// included in more than one block is the last one indexed. ok is false when
// nothing is stored for hash.
func (txi *TxIndex) storedPosition(hash []byte) (pos TxPosition, ok bool, err error) {
	raw, err := txi.store.Get(hash)
	if err != nil {
		return TxPosition{}, false, err
	}
	if raw == nil {
		return TxPosition{}, false, nil
	}
	pos.Hash = hash
	for len(raw) > 0 {
		tag, n := binary.Uvarint(raw)
		if n <= 0 {
			return TxPosition{}, false, errors.New("error reading TxResult: bad field tag")
		}
		field, wireType := tag>>3, tag&7
		if field > 2 {
			break // fields are encoded in order; the rest is the tx and its result
		}
		if wireType != 0 {
			return TxPosition{}, false, fmt.Errorf("error reading TxResult: field %d has wire type %d", field, wireType)
		}
		raw = raw[n:]
		v, m := binary.Uvarint(raw)
		if m <= 0 {
			return TxPosition{}, false, errors.New("error reading TxResult: bad varint")
		}
		raw = raw[m:]
		if field == 1 {
			pos.Height = int64(v)
		} else {
			pos.Index = uint32(v)
		}
	}
	return pos, true, nil
}

// SearchPositions runs the same matching as Search but returns only the
// positions of the matched transactions, without decoding them. Callers
// order and page the positions, then Get only the page. A query whose every
// condition matches more than maxMatches index entries (0 = no limit) fails
// with ErrTooManyMatches instead of building an unbounded result.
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

	st := &scanState{maxMatches: maxMatches}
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
		// Each read loads the whole stored result, so check often enough for
		// heavy_request_timeout to cut a search over large txs promptly.
		if len(seen)%100 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		p, ok, err := txi.storedPosition(h)
		if err != nil {
			return nil, fmt.Errorf("failed to get Tx{%X}: %w", h, err)
		}
		if !ok {
			return nil, fmt.Errorf("tx (%X) is indexed but its result is missing", h)
		}
		out = append(out, p)
	}
	return out, nil
}
