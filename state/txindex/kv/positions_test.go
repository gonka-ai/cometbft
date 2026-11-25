package kv

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	db "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/state/txindex"
	"github.com/cometbft/cometbft/types"
)

var (
	posTypes  = []string{"account", "transfer", "message"}
	posKeys   = []string{"number", "owner", "amount", "sender"}
	posValues = []string{"1", "2", "5", "10", "300", "-3", "1.5", "Ivan", "/Ivan/", "Iv an", "a/b/c", "bob", "12345678901234567890"}
)

// buildRandomIndex indexes txs over several heights with random events, through
// both AddBatch and Index, plus a re-included tx and deprecated-format keys.
func buildRandomIndex(t *testing.T, r *rand.Rand) (*TxIndex, map[string]bool) {
	t.Helper()
	txi := NewTxIndex(db.NewMemDB())
	reincluded := map[string]bool{}
	mk := func(h int64, i uint32, tag string, code uint32) *abci.TxResult {
		var events []abci.Event
		for e := 0; e < 1+r.Intn(3); e++ {
			ev := abci.Event{Type: posTypes[r.Intn(len(posTypes))]}
			for a := 0; a < 1+r.Intn(3); a++ {
				ev.Attributes = append(ev.Attributes, abci.EventAttribute{
					Key: posKeys[r.Intn(len(posKeys))], Value: posValues[r.Intn(len(posValues))], Index: r.Intn(5) > 0,
				})
			}
			events = append(events, ev)
		}
		return &abci.TxResult{Height: h, Index: i, Tx: types.Tx(fmt.Sprintf("tx-%d-%d-%s", h, i, tag)),
			Result: abci.ExecTxResult{Code: code, Events: events}}
	}
	for h := int64(1); h <= 30; h++ {
		n := r.Intn(6)
		if h%2 == 0 {
			b := txindex.NewBatch(int64(n))
			for i := 0; i < n; i++ {
				require.NoError(t, b.Add(mk(h, uint32(i), "", 0)))
			}
			require.NoError(t, txi.AddBatch(b))
		} else {
			for i := 0; i < n; i++ {
				require.NoError(t, txi.Index(mk(h, uint32(i), "", 0)))
			}
		}
	}
	// Same tx bytes included twice: failed at 31, successful at 33 (and the reverse).
	for _, pair := range [][2]uint32{{1, 0}, {0, 1}} {
		tag := fmt.Sprintf("dup%d", pair[0])
		first, second := mk(31+int64(pair[0]), 7, tag, pair[0]), mk(33+int64(pair[0]), 2, tag, pair[1])
		second.Tx = first.Tx
		require.NoError(t, txi.Index(first))
		require.NoError(t, txi.Index(second))
		reincluded[string(types.Tx(first.Tx).Hash())] = true
	}
	// Deprecated keys (no event sequence), as written by older releases.
	old := &abci.TxResult{Height: 40, Index: 3, Tx: types.Tx("tx-old"), Result: abci.ExecTxResult{}}
	hash := types.Tx(old.Tx).Hash()
	raw, err := old.Marshal()
	require.NoError(t, err)
	b := txi.store.NewBatch()
	require.NoError(t, b.Set([]byte("account.number/2/40/3"), hash))
	require.NoError(t, b.Set([]byte("account.owner/Ivan/40/3"), hash))
	require.NoError(t, b.Set([]byte("tx.height/40/40/3"), hash))
	require.NoError(t, b.Set(hash, raw))
	require.NoError(t, b.WriteSync())
	return txi, reincluded
}

func randomCondition(r *rand.Rand) string {
	tag := posTypes[r.Intn(len(posTypes))] + "." + posKeys[r.Intn(len(posKeys))]
	v := posValues[r.Intn(len(posValues))]
	num := []string{"0", "1", "2", "5", "10", "300", "1.5", "-3"}[r.Intn(8)]
	switch r.Intn(9) {
	case 0:
		return fmt.Sprintf("%s = '%s'", tag, v)
	case 1:
		return fmt.Sprintf("%s CONTAINS '%s'", tag, strings.Trim(v[:1+r.Intn(len(v))], "/"))
	case 2:
		return tag + " EXISTS"
	case 3:
		return fmt.Sprintf("%s %s %s", tag, []string{"<", "<=", ">", ">="}[r.Intn(4)], num)
	case 4:
		return fmt.Sprintf("%s = %s", tag, num)
	case 5:
		return fmt.Sprintf("tx.height = %d", 1+r.Intn(42))
	case 6:
		return fmt.Sprintf("tx.height %s %d", []string{"<", "<=", ">", ">="}[r.Intn(4)], r.Intn(42))
	case 7:
		lo := r.Intn(40)
		return fmt.Sprintf("tx.height >= %d AND tx.height <= %d", lo, lo+r.Intn(10))
	default:
		return fmt.Sprintf("%s >= %s AND %s <= %d", tag, num, tag, 10+r.Intn(400))
	}
}

func TestSearchPositionsMatchesSearch(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		r := rand.New(rand.NewSource(seed))
		txi, reincluded := buildRandomIndex(t, r)
		queries := []string{"tx.height > 0", "account.number = 2", "account.owner = 'Ivan'", "tx.height = 40", "tx.height >= 33"}
		for i := 0; i < 600; i++ {
			conds := []string{randomCondition(r)}
			for j := r.Intn(3); j > 0; j-- {
				conds = append(conds, randomCondition(r))
			}
			queries = append(queries, strings.Join(conds, " AND "))
		}
		nonEmpty := 0
		for _, qs := range queries {
			q, err := query.New(qs)
			if err != nil {
				continue
			}
			want, err := txi.Search(context.Background(), q)
			require.NoError(t, err, qs)
			got, err := txi.SearchPositions(context.Background(), q, 0)
			require.NoError(t, err, qs)

			wantHashes := make([]string, 0, len(want))
			byHash := map[string]*abci.TxResult{}
			for _, res := range want {
				h := string(types.Tx(res.Tx).Hash())
				wantHashes = append(wantHashes, h)
				byHash[h] = res
			}
			gotHashes := make([]string, 0, len(got))
			for _, p := range got {
				gotHashes = append(gotHashes, string(p.Hash))
				if res, ok := byHash[string(p.Hash)]; ok && !reincluded[string(p.Hash)] {
					require.Equal(t, res.Height, p.Height, "seed %d %q", seed, qs)
					require.Equal(t, res.Index, p.Index, "seed %d %q", seed, qs)
				}
			}
			sort.Strings(wantHashes)
			sort.Strings(gotHashes)
			require.Equal(t, wantHashes, gotHashes, "seed %d %q", seed, qs)
			if len(want) > 0 {
				nonEmpty++
			}
		}
		require.Greater(t, nonEmpty, 100, "seed %d: too few queries with results to be meaningful", seed)
	}
}

func TestSearchPositionsHashQuery(t *testing.T) {
	txi, _ := buildRandomIndex(t, rand.New(rand.NewSource(7)))
	res := &abci.TxResult{Height: 50, Index: 4, Tx: types.Tx("by-hash")}
	require.NoError(t, txi.Index(res))
	hash := types.Tx(res.Tx).Hash()

	got, err := txi.SearchPositions(context.Background(), query.MustCompile(fmt.Sprintf("tx.hash = '%X'", hash)), 1)
	require.NoError(t, err)
	require.Equal(t, []TxPosition{{Height: 50, Index: 4, Hash: hash}}, got)

	got, err = txi.SearchPositions(context.Background(), query.MustCompile("tx.hash = 'DEADBEEF'"), 1)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestSearchPositionsReincludedTxKeepsLatestPosition(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	ev := []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{{Key: "recipient", Value: "bob", Index: true}}}}
	first := &abci.TxResult{Height: 5, Index: 1, Tx: types.Tx("same"), Result: abci.ExecTxResult{Code: 1, Events: ev}}
	second := &abci.TxResult{Height: 9, Index: 0, Tx: types.Tx("same"), Result: abci.ExecTxResult{Code: 0, Events: ev}}
	require.NoError(t, txi.Index(first))
	require.NoError(t, txi.Index(second))

	got, err := txi.SearchPositions(context.Background(), query.MustCompile("transfer.recipient = 'bob'"), 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	stored, err := txi.Get(types.Tx("same").Hash())
	require.NoError(t, err)
	require.Equal(t, stored.Height, got[0].Height)
	require.Equal(t, stored.Index, got[0].Index)
}

func TestSearchPositionsMatchBudget(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	for h := int64(1); h <= 50; h++ {
		require.NoError(t, txi.Index(&abci.TxResult{Height: h, Tx: types.Tx(fmt.Sprintf("tx-%d", h)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true},
				{Key: "amount", Value: fmt.Sprint(h), Index: true},
			}}}}}))
	}
	ctx := context.Background()
	for _, qs := range []string{
		"transfer.recipient = 'bob'", "transfer.recipient EXISTS", "transfer.recipient CONTAINS 'o'",
		"transfer.amount > 0", "tx.height > 0", "tx.height >= 1 AND tx.height <= 50",
	} {
		_, err := txi.SearchPositions(ctx, query.MustCompile(qs), 49)
		require.ErrorIs(t, err, ErrTooManyMatches, qs)
		require.ErrorContains(t, err, "rpc.max_tx_search_matches", qs)

		got, err := txi.SearchPositions(ctx, query.MustCompile(qs), 50)
		require.NoError(t, err, qs)
		require.Len(t, got, 50, qs)

		got, err = txi.SearchPositions(ctx, query.MustCompile(qs), 0)
		require.NoError(t, err, qs)
		require.Len(t, got, 50, qs)
	}
	// A narrow condition first keeps a broad one under budget only if each
	// condition alone is under budget: the budget bounds each scan.
	_, err := txi.SearchPositions(ctx, query.MustCompile("transfer.amount = 7 AND transfer.recipient = 'bob'"), 10)
	require.ErrorIs(t, err, ErrTooManyMatches)
	got, err := txi.SearchPositions(ctx, query.MustCompile("transfer.amount = 7 AND tx.height > 0"), 10)
	require.NoError(t, err)
	require.Len(t, got, 1)
}

func TestSearchPositionsCancelled(t *testing.T) {
	txi, _ := buildRandomIndex(t, rand.New(rand.NewSource(3)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := txi.SearchPositions(ctx, query.MustCompile("tx.height > 0"), 0)
	require.ErrorIs(t, err, context.Canceled)
	for _, after := range []int32{1, 5, 20} {
		_, err := txi.SearchPositions(&cancelAfterCtx{Context: context.Background(), after: after}, query.MustCompile("tx.height > 0"), 0)
		require.ErrorIs(t, err, context.Canceled, "after=%d", after)
	}
}

func TestSearchPositionsDoesNotDecode(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	for h := int64(1); h <= 20; h++ {
		require.NoError(t, txi.Index(&abci.TxResult{Height: h, Tx: types.Tx(fmt.Sprintf("tx-%d", h)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true}}}}}}))
	}
	// Corrupt every stored TxResult: Search must decode and fail, SearchPositions must not touch them.
	it, err := txi.store.Iterator(nil, nil)
	require.NoError(t, err)
	var hashes [][]byte
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		if len(k) == 32 && !strings.HasPrefix(k, "transfer.") && !strings.HasPrefix(k, "tx.height") {
			hashes = append(hashes, append([]byte(nil), it.Key()...))
		}
	}
	require.NoError(t, it.Close())
	require.Len(t, hashes, 20)
	for _, h := range hashes {
		require.NoError(t, txi.store.Set(h, []byte{0xff, 0xff, 0xff}))
	}
	_, err = txi.Search(context.Background(), query.MustCompile("transfer.recipient = 'bob'"))
	require.Error(t, err)
	got, err := txi.SearchPositions(context.Background(), query.MustCompile("transfer.recipient = 'bob'"), 0)
	require.NoError(t, err)
	require.Len(t, got, 20)
}

// countingDB counts iterator steps, to check that a scan stops at the budget.
type countingDB struct {
	db.DB
	steps *int
}

type countingIt struct {
	db.Iterator
	steps *int
}

func (c countingDB) Iterator(start, end []byte) (db.Iterator, error) {
	it, err := c.DB.Iterator(start, end)
	return countingIt{it, c.steps}, err
}

func (c countingDB) ReverseIterator(start, end []byte) (db.Iterator, error) {
	it, err := c.DB.ReverseIterator(start, end)
	return countingIt{it, c.steps}, err
}

func (c countingIt) Next() { *c.steps++; c.Iterator.Next() }

func TestSearchPositionsStopsScanningAtBudget(t *testing.T) {
	steps := 0
	txi := NewTxIndex(countingDB{db.NewMemDB(), &steps})
	b := txindex.NewBatch(2000)
	for i := 0; i < 2000; i++ {
		require.NoError(t, b.Add(&abci.TxResult{Height: 1, Index: uint32(i), Tx: types.Tx(fmt.Sprintf("tx-%d", i)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true}, {Key: "amount", Value: fmt.Sprint(i), Index: true},
			}}}}}))
	}
	require.NoError(t, txi.AddBatch(b))
	for _, qs := range []string{
		"transfer.recipient = 'bob'",      // EQ
		"transfer.recipient EXISTS",       // EXISTS
		"transfer.recipient CONTAINS 'o'", // CONTAINS
		"transfer.amount >= 0",            // range
	} {
		steps = 0
		_, err := txi.SearchPositions(context.Background(), query.MustCompile(qs), 10)
		require.ErrorIs(t, err, ErrTooManyMatches, qs)
		require.Less(t, steps, 50, "%s: scanned %d entries past a budget of 10", qs, steps)
	}
}
