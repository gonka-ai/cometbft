package core

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
)

func testLimiter(max int, wait time.Duration) *HeavyRequestLimiter {
	l := NewHeavyRequestLimiter(max)
	l.searches.wait, l.blocks.wait = wait, wait
	return l
}

// inUse is the number of slots taken in both classes.
func inUse(l *HeavyRequestLimiter) int { return len(l.searches.ch) + len(l.blocks.ch) }

// holdAll takes every slot of both classes until the returned func is called.
func holdAll(t *testing.T, l *HeavyRequestLimiter) func() {
	t.Helper()
	var rels []func()
	for _, kind := range []heavyKind{heavySearch, heavyBlock} {
		for i := 0; i < cap(l.searches.ch); i++ {
			r, err := l.acquire(context.Background(), kind)
			require.NoError(t, err)
			rels = append(rels, r)
		}
	}
	return func() {
		for _, r := range rels {
			r()
		}
	}
}

func TestHeavyRequestLimiter(t *testing.T) {
	require.Nil(t, NewHeavyRequestLimiter(0))
	require.Nil(t, NewHeavyRequestLimiter(-1))
	var none *HeavyRequestLimiter
	release, err := none.acquire(context.Background(), heavySearch)
	require.NoError(t, err)
	release()

	l := testLimiter(2, 50*time.Millisecond)
	r1, err := l.acquire(context.Background(), heavySearch)
	require.NoError(t, err)
	r2, err := l.acquire(context.Background(), heavySearch)
	require.NoError(t, err)

	start := time.Now()
	_, err = l.acquire(context.Background(), heavySearch)
	require.ErrorIs(t, err, ErrHeavyRequestsBusy)
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond, "must wait before refusing")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = l.acquire(ctx, heavySearch)
	require.ErrorIs(t, err, context.Canceled)

	// Full search slots do not hold up block reads, and the reverse.
	b1, err := l.acquire(context.Background(), heavyBlock)
	require.NoError(t, err)
	b2, err := l.acquire(context.Background(), heavyBlock)
	require.NoError(t, err)
	_, err = l.acquire(context.Background(), heavyBlock)
	require.ErrorIs(t, err, ErrHeavyRequestsBusy)
	b1()
	b2()

	// A slot freed while waiting is taken.
	l.searches.wait = 5 * time.Second
	go func() { time.Sleep(20 * time.Millisecond); r1() }()
	r3, err := l.acquire(context.Background(), heavySearch)
	require.NoError(t, err)
	r2()
	r3()
	require.Equal(t, 0, inUse(l))
}

// Test flow:
//  1. Take every search slot, as slow searches would.
//  2. Call block, block_by_hash, block_results and tx with proof.
//  3. Check they are served at once, then fill the block slots instead and
//     check searches still run.
func TestBlockReadsDoNotWaitForSearches(t *testing.T) {
	limiter := testLimiter(1, 5*time.Second)
	env := &Environment{
		BlockIndexer:  &fakeBlockIndexer{heights: heightsRange(1, 3)},
		TxIndexer:     &fakeTxIndexer{heights: heightsRange(1, 3)},
		BlockStore:    &fakeBlockStore{},
		HeavyRequests: limiter,
	}
	ctx := &rpctypes.Context{}
	h := int64(1)

	hold, err := limiter.acquire(context.Background(), heavySearch)
	require.NoError(t, err)
	start := time.Now()
	_, err = env.Block(ctx, &h)
	require.NoError(t, err)
	_, err = env.BlockByHash(ctx, []byte{1})
	require.NoError(t, err)
	_, err = env.Tx(ctx, []byte{1}, true)
	require.NoError(t, err)
	tooHigh := int64(1000) // fails after taking its slot; the fakes have no state store
	_, err = env.BlockResults(ctx, &tooHigh)
	require.ErrorContains(t, err, "must be less than or equal to the current blockchain height")
	require.Less(t, time.Since(start), time.Second, "block reads waited for search slots")
	hold()

	hold, err = limiter.acquire(context.Background(), heavyBlock)
	require.NoError(t, err)
	defer hold()
	start = time.Now()
	_, err = env.BlockSearch(ctx, "block.height > 0", nil, nil, "")
	require.NoError(t, err)
	_, err = env.TxSearch(ctx, "tx.height > 0", false, nil, nil, "")
	require.NoError(t, err)
	require.Less(t, time.Since(start), time.Second, "searches waited for block slots")
}

// A nil *rpctypes.Context used to be accepted by the methods that ignored it.
func TestHeavyMethodsAcceptNilContext(t *testing.T) {
	env := &Environment{
		BlockIndexer:  &fakeBlockIndexer{heights: heightsRange(1, 3)},
		TxIndexer:     &fakeTxIndexer{heights: heightsRange(1, 3)},
		BlockStore:    &fakeBlockStore{},
		HeavyRequests: testLimiter(1, time.Second),
	}
	h := int64(1)
	_, err := env.Block(nil, &h)
	require.NoError(t, err)
	_, err = env.BlockByHash(nil, []byte{1})
	require.NoError(t, err)
	_, err = env.Tx(nil, []byte{1}, true)
	require.NoError(t, err)
	tooHigh := int64(1000)
	_, err = env.BlockResults(nil, &tooHigh)
	require.ErrorContains(t, err, "must be less than or equal to the current blockchain height")
}

func TestHeavyMethodsAreLimited(t *testing.T) {
	limiter := testLimiter(1, 20*time.Millisecond)
	env := &Environment{
		BlockIndexer:  &fakeBlockIndexer{heights: heightsRange(1, 3)},
		TxIndexer:     &fakeTxIndexer{heights: heightsRange(1, 3)},
		BlockStore:    &fakeBlockStore{},
		HeavyRequests: limiter,
	}
	ctx := &rpctypes.Context{}
	h := int64(1)

	hold := holdAll(t, limiter)

	calls := map[string]func() error{
		"block_search":  func() error { _, err := env.BlockSearch(ctx, "block.height > 0", nil, nil, ""); return err },
		"tx_search":     func() error { _, err := env.TxSearch(ctx, "tx.height > 0", false, nil, nil, ""); return err },
		"block":         func() error { _, err := env.Block(ctx, &h); return err },
		"block_by_hash": func() error { _, err := env.BlockByHash(ctx, []byte{1}); return err },
		"block_results": func() error { _, err := env.BlockResults(ctx, &h); return err },
		"tx prove":      func() error { _, err := env.Tx(ctx, []byte{1}, true); return err },
	}
	for name, call := range calls {
		require.ErrorIs(t, call(), ErrHeavyRequestsBusy, name)
	}

	// tx without proof reads one index entry and is not limited.
	_, err := env.Tx(ctx, []byte{1}, false)
	require.NoError(t, err)

	hold()
	for _, name := range []string{"block_search", "tx_search", "tx prove"} {
		require.NoError(t, calls[name](), name)
		require.Equal(t, 0, inUse(limiter), "%s did not release its slot", name)
	}

	// Released on the error path too.
	tooHigh := int64(1000)
	_, err = env.BlockResults(ctx, &tooHigh)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrHeavyRequestsBusy)
	require.Equal(t, 0, inUse(limiter), "slot leaked on error")
}

func TestHeavyRequestsRunAtMostMaxAtOnce(t *testing.T) {
	const max, callers = 3, 12
	var running, peak atomic.Int32
	gate := make(chan struct{})
	bi := &fakeBlockIndexer{heights: heightsRange(1, 3), onSearch: func() {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		<-gate
		running.Add(-1)
	}}
	env := &Environment{BlockIndexer: bi, BlockStore: &fakeBlockStore{}, HeavyRequests: testLimiter(max, 10*time.Second)}

	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := env.BlockSearch(&rpctypes.Context{}, "block.height > 0", nil, nil, "")
			errs <- err
		}()
	}
	require.Eventually(t, func() bool { return running.Load() == max }, 2*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond) // give the others a chance to break in
	require.Equal(t, int32(max), running.Load())
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(max), peak.Load())
}

func TestHeavyRequestTimeout(t *testing.T) {
	newEnv := func(timeout time.Duration, limiter *HeavyRequestLimiter, onSearch func(context.Context)) *Environment {
		env := &Environment{
			BlockIndexer:  &fakeBlockIndexer{heights: heightsRange(1, 3), onSearchCtx: onSearch},
			BlockStore:    &fakeBlockStore{},
			HeavyRequests: limiter,
		}
		env.Config.HeavyRequestTimeout = timeout
		return env
	}
	ctx := &rpctypes.Context{} // no caller deadline at all, like a websocket call

	t.Run("a slow search is cut at the timeout and frees its slot", func(t *testing.T) {
		limiter := testLimiter(1, time.Second)
		var deadline bool
		env := newEnv(50*time.Millisecond, limiter, func(c context.Context) {
			_, deadline = c.Deadline()
			select {
			case <-c.Done():
			case <-time.After(2 * time.Second): // without a deadline the search would run on
			}
		})
		start := time.Now()
		_, err := env.BlockSearch(ctx, "block.height > 0", nil, nil, "")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.True(t, deadline, "search ran without a deadline")
		require.Less(t, time.Since(start), time.Second)
		require.Equal(t, 0, inUse(limiter), "slot not released after timeout")
	})
	t.Run("the timeout includes waiting for a slot", func(t *testing.T) {
		limiter := testLimiter(1, 5*time.Second)
		defer holdAll(t, limiter)()
		env := newEnv(50*time.Millisecond, limiter, nil)
		start := time.Now()
		_, err := env.TxSearch(ctx, "tx.height > 0", false, nil, nil, "")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(start), time.Second)
	})
	t.Run("never shorter than the HTTP write timeout", func(t *testing.T) {
		for _, tc := range []struct{ heavy, broadcast, want time.Duration }{
			{10 * time.Second, 10 * time.Second, 11 * time.Second}, // defaults: as v0.38.21's HTTP write timeout
			{10 * time.Second, 30 * time.Second, 31 * time.Second}, // long broadcast timeout
			{10 * time.Second, 3 * time.Second, 10 * time.Second},
			{time.Minute, 30 * time.Second, time.Minute},
			{10 * time.Second, 0, 10 * time.Second},
		} {
			var left time.Duration
			env := newEnv(tc.heavy, nil, func(c context.Context) {
				d, ok := c.Deadline()
				require.True(t, ok)
				left = time.Until(d)
			})
			env.Config.TimeoutBroadcastTxCommit = tc.broadcast
			_, err := env.BlockSearch(ctx, "block.height > 0", nil, nil, "")
			require.NoError(t, err)
			require.InDelta(t, tc.want.Seconds(), left.Seconds(), 0.5, "heavy %v broadcast %v", tc.heavy, tc.broadcast)
		}
		env := newEnv(0, nil, nil)
		env.Config.TimeoutBroadcastTxCommit = 30 * time.Second
		require.Zero(t, env.heavyRequestTimeout(), "0 still means no limit")
	})
	t.Run("0 keeps only the caller's deadline", func(t *testing.T) {
		var deadline bool
		env := newEnv(0, testLimiter(1, time.Second), func(c context.Context) { _, deadline = c.Deadline() })
		_, err := env.BlockSearch(ctx, "block.height > 0", nil, nil, "")
		require.NoError(t, err)
		require.False(t, deadline)
	})
	t.Run("an earlier caller deadline still wins", func(t *testing.T) {
		env := newEnv(time.Hour, nil, func(c context.Context) {
			select {
			case <-c.Done():
			case <-time.After(2 * time.Second):
			}
		})
		c, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		_, err := env.BlockSearch(&rpctypes.Context{Ctx: c}, "block.height > 0", nil, nil, "")
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
	t.Run("every heavy method is bounded", func(t *testing.T) {
		limiter := testLimiter(1, 5*time.Second)
		defer holdAll(t, limiter)()
		env := newEnv(30*time.Millisecond, limiter, nil)
		env.TxIndexer = &fakeTxIndexer{heights: heightsRange(1, 3)}
		h := int64(1)
		for name, call := range map[string]func() error{
			"block":         func() error { _, err := env.Block(ctx, &h); return err },
			"block_by_hash": func() error { _, err := env.BlockByHash(ctx, []byte{1}); return err },
			"block_results": func() error { _, err := env.BlockResults(ctx, &h); return err },
			"tx prove":      func() error { _, err := env.Tx(ctx, []byte{1}, true); return err },
			"block_search":  func() error { _, err := env.BlockSearch(ctx, "block.height > 0", nil, nil, ""); return err },
			"tx_search":     func() error { _, err := env.TxSearch(ctx, "tx.height > 0", false, nil, nil, ""); return err },
		} {
			require.ErrorIs(t, call(), context.DeadlineExceeded, name)
		}
	})
}
