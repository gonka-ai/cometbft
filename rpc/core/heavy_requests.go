package core

import (
	"context"
	"errors"
	"time"

	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
)

// heavyRequestWait is how long a heavy call waits for a free slot before it
// is refused as busy.
const heavyRequestWait = 2 * time.Second

// ErrHeavyRequestsBusy is returned when all heavy request slots stay taken
// for heavyRequestWait.
var ErrHeavyRequestsBusy = errors.New("node is busy with other heavy requests (rpc.max_concurrent_heavy_requests); retry later")

// heavyKind is the class of a heavy call. Each class has its own slots, so
// slow searches cannot keep single block reads waiting.
type heavyKind int

const (
	heavySearch heavyKind = iota // tx_search, block_search
	heavyBlock                   // block, block_by_hash, block_results, tx with prove=true
)

// HeavyRequestLimiter bounds how many heavy RPC calls run at the same time:
// up to max searches and, separately, up to max single block reads. A node
// has one limiter for its public RPC server (HTTP and websocket) and another
// for in-process callers (local client), so one cannot starve the other. A
// nil limiter imposes no limit.
type HeavyRequestLimiter struct {
	searches *slots
	blocks   *slots
}

type slots struct {
	ch   chan struct{}
	wait time.Duration
}

// NewHeavyRequestLimiter returns a limiter with max slots per class, or nil
// (no limit) when max <= 0.
func NewHeavyRequestLimiter(max int) *HeavyRequestLimiter {
	if max <= 0 {
		return nil
	}
	return &HeavyRequestLimiter{
		searches: &slots{ch: make(chan struct{}, max), wait: heavyRequestWait},
		blocks:   &slots{ch: make(chan struct{}, max), wait: heavyRequestWait},
	}
}

func (l *HeavyRequestLimiter) acquire(ctx context.Context, kind heavyKind) (release func(), err error) {
	if l == nil {
		return func() {}, nil
	}
	if kind == heavyBlock {
		return l.blocks.acquire(ctx)
	}
	return l.searches.acquire(ctx)
}

// acquire takes a slot, waiting up to the limiter's wait time or until ctx is
// done. The returned release must be called exactly once.
func (l *slots) acquire(ctx context.Context) (release func(), err error) {
	select {
	case l.ch <- struct{}{}:
		return l.release, nil
	default:
	}
	timer := time.NewTimer(l.wait)
	defer timer.Stop()
	select {
	case l.ch <- struct{}{}:
		return l.release, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, ErrHeavyRequestsBusy
	}
}

func (l *slots) release() { <-l.ch }

// heavyRequestTimeout is rpc.heavy_request_timeout, but never shorter than
// timeout_broadcast_tx_commit + 1s: the node raises the HTTP write timeout to
// that, and v0.38.21 bounded these calls over HTTP only by it, so a node with
// a long broadcast timeout keeps serving the slow calls it served before.
func (env *Environment) heavyRequestTimeout() time.Duration {
	d := env.Config.HeavyRequestTimeout
	if d <= 0 {
		return 0
	}
	if b := env.Config.TimeoutBroadcastTxCommit; b > 0 && d < b+time.Second {
		d = b + time.Second
	}
	return d
}

// startHeavy bounds a heavy call: it gets heavyRequestTimeout (counted
// from arrival, including the wait for a slot) on top of the caller's context,
// whatever the transport (HTTP, websocket, in-process), and takes a slot of
// the given class from this environment's limiter. The returned context
// carries the deadline; call done exactly once. A nil ctx is treated as an
// empty one, as the methods that used to ignore it allowed.
func (env *Environment) startHeavy(ctx *rpctypes.Context, kind heavyKind) (*rpctypes.Context, func(), error) {
	if ctx == nil {
		ctx = &rpctypes.Context{}
	}
	c, cancel := ctx.Context(), context.CancelFunc(func() {})
	if d := env.heavyRequestTimeout(); d > 0 {
		c, cancel = context.WithTimeout(c, d)
	}
	release, err := env.HeavyRequests.acquire(c, kind)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	bounded := *ctx
	bounded.Ctx = c
	return &bounded, func() { release(); cancel() }, nil
}
