package core

import (
	"context"
	"errors"
	"time"
)

// heavyRequestWait is how long a heavy call waits for a free slot before it
// is refused as busy.
const heavyRequestWait = 2 * time.Second

// ErrHeavyRequestsBusy is returned when all heavy request slots stay taken
// for heavyRequestWait.
var ErrHeavyRequestsBusy = errors.New("node is busy with other heavy requests (rpc.max_concurrent_heavy_requests); retry later")

// HeavyRequestLimiter bounds how many heavy RPC calls (searches and full
// block loads) run at the same time. One limiter is shared by every
// Environment of a node, so HTTP, websocket and in-process (local client)
// calls draw from the same slots. A nil limiter imposes no limit.
type HeavyRequestLimiter struct {
	slots chan struct{}
	wait  time.Duration
}

// NewHeavyRequestLimiter returns a limiter with max slots, or nil (no limit)
// when max <= 0.
func NewHeavyRequestLimiter(max int) *HeavyRequestLimiter {
	if max <= 0 {
		return nil
	}
	return &HeavyRequestLimiter{slots: make(chan struct{}, max), wait: heavyRequestWait}
}

// acquire takes a slot, waiting up to the limiter's wait time or until ctx is
// done. The returned release must be called exactly once.
func (l *HeavyRequestLimiter) acquire(ctx context.Context) (release func(), err error) {
	if l == nil {
		return func() {}, nil
	}
	select {
	case l.slots <- struct{}{}:
		return l.release, nil
	default:
	}
	timer := time.NewTimer(l.wait)
	defer timer.Stop()
	select {
	case l.slots <- struct{}{}:
		return l.release, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, ErrHeavyRequestsBusy
	}
}

func (l *HeavyRequestLimiter) release() { <-l.slots }
