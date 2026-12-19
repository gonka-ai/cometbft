package conn

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// RecvBudget is the shared cap on incomplete receive buffers.
// The switch owns one budget and passes it to every connection. Tests build
// their own so they do not share a package-level counter.
type RecvBudget struct {
	mu      sync.Mutex
	limit   int64
	used    int64
	holders map[*MConnection]struct{}
}

// NewRecvBudget returns a budget with the given limit.
// A limit of 0 uses defaultMaxPendingRecvBytes when the first connection is created.
func NewRecvBudget(limit int64) *RecvBudget {
	if limit < 0 {
		limit = 0
	}
	return &RecvBudget{
		limit:   limit,
		holders: make(map[*MConnection]struct{}),
	}
}

// Limit returns the shared cap in bytes.
func (b *RecvBudget) Limit() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.limit
}

// Used returns the capacity currently charged above each connection's floor.
func (b *RecvBudget) Used() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *RecvBudget) ensureLimit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 {
		return
	}
	b.limit = defaultMaxPendingRecvBytes
}

// reserve charges newCap, evicting the oldest incomplete peers only when the result fits.
func (b *RecvBudget) reserve(ch *Channel, newCap int, startIncomplete, completing bool) ([]*MConnection, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	c := ch.conn
	if c.condemned {
		return nil, fmt.Errorf("peer exceeded in-flight receive budget")
	}
	if newCap <= ch.recvAccounted {
		b.noteMessage(ch, startIncomplete, completing)
		return nil, nil
	}
	delta := newCap - ch.recvAccounted
	if c.accounted()+delta > c.recvByteBudget {
		return nil, fmt.Errorf("peer exceeded in-flight receive budget: %d+%d > %d", c.accounted(), delta, c.recvByteBudget)
	}

	oldShare := c.sharedUsage()
	newShare := sharedAmount(c.accounted()+delta, c.recvFloor())
	// The resulting charge has to fit in the cap by itself.
	if int64(newShare) > b.limit {
		return nil, fmt.Errorf("node exceeded in-flight receive budget: %d > %d", newShare, b.limit)
	}
	need := newShare - oldShare
	if need < 0 {
		need = 0
	}

	var victims []*MConnection
	if b.used+int64(need) > b.limit {
		victims = b.victimsFor(c, b.used+int64(need)-b.limit)
		if victims == nil {
			return nil, fmt.Errorf("node exceeded in-flight receive budget: %d+%d > %d", b.used, need, b.limit)
		}
		for _, v := range victims {
			b.condemn(v)
		}
	}

	ch.recvAccounted += delta
	if gained := c.sharedUsage() - oldShare; gained > 0 {
		b.used += int64(gained)
	}
	b.noteMessage(ch, startIncomplete, completing)
	b.holders[c] = struct{}{}
	return victims, nil
}

func (b *RecvBudget) noteMessage(ch *Channel, startIncomplete, completing bool) {
	if startIncomplete && ch.incompleteSince.IsZero() {
		ch.incompleteSince = time.Now()
	}
	if completing {
		ch.incompleteSince = time.Time{}
	}
}

type recvCandidate struct {
	conn  *MConnection
	since time.Time
	share int
}

// Oldest incomplete peers that cover shortfall, unprotected first. Nil if they cannot.
func (b *RecvBudget) victimsFor(self *MConnection, shortfall int64) []*MConnection {
	if shortfall <= 0 {
		return nil
	}
	unprotected := b.recvCandidates(self, false)
	victims, freed, ok := coverShortfall(unprotected, shortfall)
	if ok {
		return victims
	}
	if !self.config.RecvProtected {
		return nil
	}
	protected := b.recvCandidates(self, true)
	more, _, ok := coverShortfall(protected, shortfall-freed)
	if !ok {
		return nil
	}
	return append(victims, more...)
}

func (b *RecvBudget) recvCandidates(self *MConnection, wantProtected bool) []recvCandidate {
	candidates := make([]recvCandidate, 0, len(b.holders))
	for c := range b.holders {
		if c == self || c.condemned || c.config.RecvProtected != wantProtected {
			continue
		}
		since, ok := c.oldestIncomplete()
		if !ok {
			continue
		}
		share := c.freeable()
		if share == 0 {
			continue
		}
		candidates = append(candidates, recvCandidate{conn: c, since: since, share: share})
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].since.Before(candidates[j].since)
	})
	return candidates
}

// Oldest prefix that covers shortfall. A short list is returned when it does not.
func coverShortfall(candidates []recvCandidate, shortfall int64) ([]*MConnection, int64, bool) {
	if shortfall <= 0 {
		return nil, 0, true
	}
	var victims []*MConnection
	var freed int64
	for _, cand := range candidates {
		victims = append(victims, cand.conn)
		freed += int64(cand.share)
		if freed >= shortfall {
			return victims, freed, true
		}
	}
	return victims, freed, false
}

func (c *MConnection) oldestIncomplete() (time.Time, bool) {
	var since time.Time
	found := false
	for _, ch := range c.channels {
		if ch.incompleteSince.IsZero() {
			continue
		}
		if !found || ch.incompleteSince.Before(since) {
			since = ch.incompleteSince
			found = true
		}
	}
	return since, found
}

func sharedAmount(accounted, floor int) int {
	if accounted <= floor {
		return 0
	}
	return accounted - floor
}

// Shared bytes condemning c would release. Delivered bytes stay charged.
func (c *MConnection) freeable() int {
	old := c.sharedUsage()
	kept := 0
	for _, ch := range c.channels {
		if ch.incompleteSince.IsZero() {
			kept += ch.recvAccounted
		}
	}
	remain := sharedAmount(kept, c.recvFloor())
	if old <= remain {
		return 0
	}
	return old - remain
}

// Drops c's incomplete charge. Delivered bytes stay until releaseChannel.
func (b *RecvBudget) condemn(c *MConnection) {
	c.condemned = true
	b.used -= int64(c.freeable())
	if b.used < 0 {
		b.used = 0
	}
	for _, ch := range c.channels {
		if ch.incompleteSince.IsZero() {
			continue
		}
		ch.recvAccounted = 0
		ch.incompleteSince = time.Time{}
	}
	if c.accounted() == 0 {
		delete(b.holders, c)
	}
}

func (b *RecvBudget) subtract(c *MConnection) {
	b.used -= int64(c.sharedUsage())
	if b.used < 0 {
		b.used = 0
	}
}

// forget drops whatever charge c still holds. Called from c's receive loop.
func (b *RecvBudget) forget(c *MConnection) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subtract(c)
	for _, ch := range c.channels {
		ch.recvAccounted = 0
		ch.incompleteSince = time.Time{}
	}
	delete(b.holders, c)
}

// releaseChannel drops one channel's charge after onReceive returns.
func (b *RecvBudget) releaseChannel(ch *Channel) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := ch.conn
	old := c.sharedUsage()
	ch.recvAccounted = 0
	ch.incompleteSince = time.Time{}
	now := c.sharedUsage()
	b.used -= int64(old - now)
	if b.used < 0 {
		b.used = 0
	}
	if c.accounted() == 0 {
		delete(b.holders, c)
	}
}
