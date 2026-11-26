package kv

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync/atomic"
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
		txi, _ := buildRandomIndex(t, r)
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
			// With a budget, the answer is the same or an explicit budget error.
			if budgeted, err := txi.SearchPositions(context.Background(), q, 40); err != nil {
				require.ErrorIs(t, err, ErrTooManyMatches, qs)
			} else {
				require.ElementsMatch(t, got, budgeted, qs)
			}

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
				if res, ok := byHash[string(p.Hash)]; ok { // re-included txs too: same position as Search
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

func TestSearchPositionsReincludedTxUsesStoredPosition(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	ev := []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{{Key: "recipient", Value: "bob", Index: true}}}}
	first := &abci.TxResult{Height: 5, Index: 1, Tx: types.Tx("same"), Result: abci.ExecTxResult{Code: 1, Events: ev}}
	second := &abci.TxResult{Height: 9, Index: 0, Tx: types.Tx("same"), Result: abci.ExecTxResult{Code: 0, Events: ev}}
	require.NoError(t, txi.Index(first))
	require.NoError(t, txi.Index(second))

	stored, err := txi.Get(types.Tx("same").Hash())
	require.NoError(t, err)
	// The second query only scans the entry at height 5, but Search orders the
	// tx by the stored result (height 9), so SearchPositions must too.
	for _, qs := range []string{"transfer.recipient = 'bob'", "transfer.recipient = 'bob' AND tx.height < 8"} {
		got, err := txi.SearchPositions(context.Background(), query.MustCompile(qs), 0)
		require.NoError(t, err, qs)
		require.Len(t, got, 1, qs)
		require.Equal(t, stored.Height, got[0].Height, qs)
		require.Equal(t, stored.Index, got[0].Index, qs)
	}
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
	// A selective first condition bounds the later ones: they only count
	// entries that survive the intersection.
	for _, qs := range []string{
		"transfer.amount = 7 AND transfer.recipient = 'bob'",
		"transfer.amount = 7 AND transfer.recipient EXISTS",
		"transfer.amount = 7 AND transfer.recipient CONTAINS 'o'",
		"transfer.amount = 7 AND tx.height > 0",
	} {
		got, err := txi.SearchPositions(ctx, query.MustCompile(qs), 10)
		require.NoError(t, err, qs)
		require.Len(t, got, 1, qs)
	}
	// Only a query whose every condition is over the budget fails.
	_, err := txi.SearchPositions(ctx, query.MustCompile("transfer.recipient = 'bob' AND transfer.amount > 0"), 10)
	require.ErrorIs(t, err, ErrTooManyMatches)
	require.ErrorContains(t, err, "every condition")
}

// A broad condition that runs first (a range, or the first condition in query
// order) is set aside and applied after a narrower one; the result is the
// same as Search's.
func TestSearchPositionsSetsAsideBroadFirstCondition(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	for h := int64(1); h <= 200; h++ {
		owner := "other"
		if h%40 == 0 {
			owner = "ivan"
		}
		require.NoError(t, txi.Index(&abci.TxResult{Height: h, Tx: types.Tx(fmt.Sprintf("tx-%d", h)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true},
				{Key: "amount", Value: fmt.Sprint(h), Index: true},
				{Key: "owner", Value: owner, Index: true},
			}}}}}))
	}
	ctx := context.Background()
	for _, tc := range []struct {
		q    string
		want int
	}{
		{"transfer.amount > 0 AND transfer.owner = 'ivan'", 5},                                // broad range first
		{"transfer.recipient = 'bob' AND transfer.owner = 'ivan'", 5},                         // broad first condition
		{"transfer.recipient EXISTS AND transfer.owner = 'ivan'", 5},                          // EXISTS
		{"transfer.recipient CONTAINS 'o' AND transfer.owner = 'ivan'", 5},                    // CONTAINS
		{"transfer.amount > 0 AND transfer.recipient = 'bob' AND transfer.owner = 'ivan'", 5}, // two set aside
		{"transfer.amount > 100 AND transfer.owner = 'ivan'", 3},                              // set-aside range still filters
		{"transfer.recipient = 'alice' AND transfer.owner = 'ivan'", 0},                       // set-aside EQ still filters
		{"transfer.amount > 0 AND transfer.owner = 'nobody'", 0},
		{"transfer.recipient = 'bob' AND transfer.owner = 'ivan' AND tx.height <= 120", 3},
	} {
		q := query.MustCompile(tc.q)
		want, err := txi.Search(ctx, q)
		require.NoError(t, err, tc.q)
		require.Len(t, want, tc.want, tc.q)
		got, err := txi.SearchPositions(ctx, q, 10)
		require.NoError(t, err, tc.q)
		require.Len(t, got, tc.want, tc.q)
		wantPos := make([]TxPosition, 0, len(want))
		for _, res := range want {
			wantPos = append(wantPos, TxPosition{Height: res.Height, Index: res.Index, Hash: types.Tx(res.Tx).Hash()})
		}
		require.ElementsMatch(t, wantPos, got, tc.q)
	}
	for _, qs := range []string{
		"transfer.amount > 0 AND transfer.recipient = 'bob'",
		"transfer.recipient = 'bob' AND transfer.owner = 'other'",
		"transfer.recipient EXISTS AND transfer.amount >= 1 AND transfer.amount <= 200",
	} {
		_, err := txi.SearchPositions(ctx, query.MustCompile(qs), 10)
		require.ErrorIs(t, err, ErrTooManyMatches, qs)
	}
}

// Each set-aside condition costs at most one budget's worth of scanning.
func TestSearchPositionsSetAsideStopsAtBudget(t *testing.T) {
	steps := 0
	txi := NewTxIndex(countingDB{db.NewMemDB(), &steps})
	b := txindex.NewBatch(2000)
	for i := 0; i < 2000; i++ {
		owner := "other"
		if i == 7 {
			owner = "ivan"
		}
		require.NoError(t, b.Add(&abci.TxResult{Height: 1, Index: uint32(i), Tx: types.Tx(fmt.Sprintf("tx-%d", i)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true}, {Key: "owner", Value: owner, Index: true},
			}}}}}))
	}
	require.NoError(t, txi.AddBatch(b))
	steps = 0
	got, err := txi.SearchPositions(context.Background(),
		query.MustCompile("transfer.recipient = 'bob' AND transfer.owner = 'ivan'"), 10)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, uint32(7), got[0].Index)
	// The set-aside condition is scanned twice: once up to the budget, then in
	// full as a later condition (as it was in v0.38.21), storing only the one
	// intersecting entry.
	require.Less(t, steps, 2000+50, "scanned %d entries", steps)
}

// Review finding: the shape of Cosmos SDK GetTxsEvent queries (one selective
// attribute AND a broad message action) must not hit the budget.
func TestSearchPositionsSelectiveThenBroad(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	for i := 0; i < 300; i++ {
		sender := "other"
		if i < 5 {
			sender = "addrX"
		}
		require.NoError(t, txi.Index(&abci.TxResult{Height: int64(i + 1), Tx: types.Tx(fmt.Sprint("tx", i)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "message", Attributes: []abci.EventAttribute{
				{Key: "sender", Value: sender, Index: true}, {Key: "action", Value: "/inference.MsgFoo", Index: true},
			}}}}}))
	}
	q := query.MustCompile("message.sender='addrX' AND message.action='/inference.MsgFoo'")
	want, err := txi.Search(context.Background(), q)
	require.NoError(t, err)
	require.Len(t, want, 5)
	got, err := txi.SearchPositions(context.Background(), q, 100)
	require.NoError(t, err)
	require.Len(t, got, 5)
	_, err = txi.SearchPositions(context.Background(), query.MustCompile("message.action='/inference.MsgFoo'"), 100)
	require.ErrorIs(t, err, ErrTooManyMatches)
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
	// Corrupt every stored TxResult after its height and index (fields 1, 2):
	// Search must decode and fail, SearchPositions reads only those two fields.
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
		raw, err := txi.store.Get(h)
		require.NoError(t, err)
		require.Equal(t, byte(1<<3), raw[0], "height must be the first field")
		_, n := binary.Uvarint(raw[1:])
		head := raw[:1+n]
		require.NoError(t, txi.store.Set(h, append(append([]byte(nil), head...), 0x1a, 0xff, 0xff, 0xff)))
	}
	_, err = txi.Search(context.Background(), query.MustCompile("transfer.recipient = 'bob'"))
	require.Error(t, err)
	got, err := txi.SearchPositions(context.Background(), query.MustCompile("transfer.recipient = 'bob'"), 0)
	require.NoError(t, err)
	require.Len(t, got, 20)
	heights := make([]int64, 0, len(got))
	for _, p := range got {
		heights = append(heights, p.Height)
	}
	sort.Slice(heights, func(i, j int) bool { return heights[i] < heights[j] })
	for i, h := range heights {
		require.Equal(t, int64(i+1), h)
	}
}

func TestStoredPosition(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	for _, res := range []*abci.TxResult{
		{Height: 7, Index: 3, Tx: types.Tx("a")},
		{Height: 1 << 40, Index: 0, Tx: types.Tx("b")}, // index 0 is not encoded
		{Height: 0, Index: 5, Tx: types.Tx("c")},
		{Height: 12, Index: 1 << 31, Tx: types.Tx("d"), Result: abci.ExecTxResult{Code: 4, Log: "x"}},
	} {
		require.NoError(t, txi.Index(res))
		hash := types.Tx(res.Tx).Hash()
		got, ok, err := txi.storedPosition(hash)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, TxPosition{Height: res.Height, Index: res.Index, Hash: hash}, got)
	}
	_, ok, err := txi.storedPosition([]byte("missing"))
	require.NoError(t, err)
	require.False(t, ok)

	for _, bad := range [][]byte{{0x08}, {0x08, 0xff}, {0x0a, 0x01, 0x00}, {0xff}} {
		require.NoError(t, txi.store.Set([]byte("bad"), bad))
		_, _, err := txi.storedPosition([]byte("bad"))
		require.Error(t, err, "%x", bad)
	}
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

// getCountingDB counts point reads (the stored TxResults SearchPositions reads).
type getCountingDB struct {
	db.DB
	gets *atomic.Int32
}

func (c getCountingDB) Get(key []byte) ([]byte, error) { c.gets.Add(1); return c.DB.Get(key) }

// errWhenCtx reports Canceled once cond holds.
type errWhenCtx struct {
	context.Context
	cond func() bool
}

func (c errWhenCtx) Err() error {
	if c.cond() {
		return context.Canceled
	}
	return nil
}

func TestSearchPositionsStopsReadingPositionsOnCancel(t *testing.T) {
	var gets atomic.Int32
	txi := NewTxIndex(getCountingDB{db.NewMemDB(), &gets})
	const n = 5000
	b := txindex.NewBatch(n)
	for i := 0; i < n; i++ {
		require.NoError(t, b.Add(&abci.TxResult{Height: 1, Index: uint32(i), Tx: types.Tx(fmt.Sprintf("tx-%d", i)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "bob", Index: true}}}}}}))
	}
	require.NoError(t, txi.AddBatch(b))

	gets.Store(0)
	ctx := errWhenCtx{Context: context.Background(), cond: func() bool { return gets.Load() >= 1500 }}
	_, err := txi.SearchPositions(ctx, query.MustCompile("transfer.recipient = 'bob'"), 0)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, gets.Load(), int32(2600), "kept reading stored results after cancel")
}

func TestSearchPositionsIndexedTxWithoutResultIsAnError(t *testing.T) {
	txi := NewTxIndex(db.NewMemDB())
	res := &abci.TxResult{Height: 3, Tx: types.Tx("gone"), Result: abci.ExecTxResult{Events: []abci.Event{
		{Type: "transfer", Attributes: []abci.EventAttribute{{Key: "recipient", Value: "bob", Index: true}}}}}}
	require.NoError(t, txi.Index(res))
	require.NoError(t, txi.store.Delete(types.Tx("gone").Hash()))

	_, err := txi.SearchPositions(context.Background(), query.MustCompile("transfer.recipient = 'bob'"), 0)
	require.ErrorContains(t, err, "is indexed but its result is missing")
}

// Review finding: entries outside the height bounds were skipped before the
// cancellation check, so such a scan ran to the end of the prefix.
func TestSearchCancelStopsScanOutsideHeightBounds(t *testing.T) {
	steps := 0
	txi := NewTxIndex(countingDB{db.NewMemDB(), &steps})
	for h := int64(1); h <= 2000; h++ {
		require.NoError(t, txi.Index(&abci.TxResult{Height: h, Tx: types.Tx(fmt.Sprintf("tx-%d", h)),
			Result: abci.ExecTxResult{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "sender", Value: "addr", Index: true}, {Key: "amount", Value: "7", Index: true},
			}}}}}))
	}
	for _, qs := range []string{
		"transfer.sender = 'addr' AND tx.height > 5000",
		"transfer.sender EXISTS AND tx.height > 5000",
		"transfer.sender CONTAINS 'dd' AND tx.height > 5000",
		"transfer.amount > 0 AND tx.height > 5000",
		"transfer.sender EXISTS AND tx.height = 5000",
	} {
		q := query.MustCompile(qs)
		got, err := txi.SearchPositions(context.Background(), q, 10)
		require.NoError(t, err, qs)
		require.Empty(t, got, qs)

		steps = 0
		_, err = txi.SearchPositions(&cancelAfterCtx{Context: context.Background(), after: 3}, q, 10)
		require.ErrorIs(t, err, context.Canceled, qs)
		require.Less(t, steps, 50, "%s: scanned %d entries after cancellation", qs, steps)

		steps = 0
		_, err = txi.Search(&cancelAfterCtx{Context: context.Background(), after: 3}, q)
		require.ErrorIs(t, err, context.Canceled, qs)
		require.Less(t, steps, 50, "%s: Search scanned %d entries after cancellation", qs, steps)
	}
}
