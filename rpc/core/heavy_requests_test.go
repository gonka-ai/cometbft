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
	l.wait = wait
	return l
}

func TestHeavyRequestLimiter(t *testing.T) {
	require.Nil(t, NewHeavyRequestLimiter(0))
	require.Nil(t, NewHeavyRequestLimiter(-1))
	var none *HeavyRequestLimiter
	release, err := none.acquire(context.Background())
	require.NoError(t, err)
	release()

	l := testLimiter(2, 50*time.Millisecond)
	r1, err := l.acquire(context.Background())
	require.NoError(t, err)
	r2, err := l.acquire(context.Background())
	require.NoError(t, err)

	start := time.Now()
	_, err = l.acquire(context.Background())
	require.ErrorIs(t, err, ErrHeavyRequestsBusy)
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond, "must wait before refusing")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = l.acquire(ctx)
	require.ErrorIs(t, err, context.Canceled)

	// A slot freed while waiting is taken.
	l.wait = 5 * time.Second
	go func() { time.Sleep(20 * time.Millisecond); r1() }()
	r3, err := l.acquire(context.Background())
	require.NoError(t, err)
	r2()
	r3()
	require.Len(t, l.slots, 0)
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

	hold, err := limiter.acquire(context.Background())
	require.NoError(t, err)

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
	_, err = env.Tx(ctx, []byte{1}, false)
	require.NoError(t, err)

	hold()
	for _, name := range []string{"block_search", "tx_search", "tx prove"} {
		require.NoError(t, calls[name](), name)
		require.Len(t, limiter.slots, 0, "%s did not release its slot", name)
	}

	// Released on the error path too.
	tooHigh := int64(1000)
	_, err = env.BlockResults(ctx, &tooHigh)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrHeavyRequestsBusy)
	require.Len(t, limiter.slots, 0, "slot leaked on error")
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
