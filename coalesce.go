package subscriber

import (
	"context"
	"sync"

	lru "github.com/hashicorp/golang-lru/v2"
)

// coalesceMaxSeenKeys caps the number of message keys whose arrival order is
// remembered per handler.
const coalesceMaxSeenKeys = 1024

// coalesceItem is a message tracked by a coalescer, with the context to process it in.
type coalesceItem struct {
	ctx  context.Context
	qmsg *QueueMessage
	// key identifies the message across redeliveries. Empty when the backend
	// has no such identifier; redeliveries are then not detected.
	key string
	// seq is the arrival order assigned by the coalescer. A redelivered
	// message keeps the seq of its first arrival.
	seq uint64
}

type coalesceResult int

const (
	// coalesceStart means a slot was acquired; the caller must process the item
	// and then call next() until it returns no further item.
	coalesceStart coalesceResult = iota
	// coalesceHeld means all slots are busy and the item is now the pending one.
	coalesceHeld
	// coalesceRefreshed means the item is a redelivery of the pending message
	// and replaced it; nothing else changed.
	coalesceRefreshed
	// coalesceStale means the item is a redelivery of a message older than the
	// pending one; it is returned as dropped and the pending one is kept.
	coalesceStale
	// coalesceDuplicate means the same message is already being processed
	// (redelivery of an in-flight message); the caller must ignore it.
	coalesceDuplicate
)

// coalescer implements coalesce_on_full: while all slots are busy, only the
// latest message is kept as pending and it is processed when a slot is freed.
// Older pending messages are superseded.
type coalescer struct {
	mu       sync.Mutex
	max      int
	running  int
	inflight map[string]int // keys of items being processed (empty keys are not tracked)
	pending  *coalesceItem
	lastSeq  uint64
	seen     *lru.Cache[string, uint64] // key -> seq of its first arrival
}

func newCoalescer(maxConcurrency int) *coalescer {
	seen, _ := lru.New[string, uint64](coalesceMaxSeenKeys) // errors only on size <= 0
	return &coalescer{
		max:      maxConcurrency,
		inflight: make(map[string]int),
		seen:     seen,
	}
}

// assignSeqLocked sets item.seq to the arrival order of its first delivery.
func (c *coalescer) assignSeqLocked(item *coalesceItem) {
	if item.key != "" {
		if seq, ok := c.seen.Get(item.key); ok {
			item.seq = seq
			return
		}
	}
	c.lastSeq++
	item.seq = c.lastSeq
	if item.key != "" {
		c.seen.Add(item.key, item.seq)
	}
}

// offer hands a newly received message to the coalescer.
// dropped is the item that lost against a newer one and must be disposed of
// by the caller: the previously pending item when the result is coalesceHeld
// (nil if there was none), or item itself when the result is coalesceStale.
func (c *coalescer) offer(item *coalesceItem) (res coalesceResult, dropped *coalesceItem) {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := item.key
	c.assignSeqLocked(item)
	if id != "" && c.inflight[id] > 0 {
		return coalesceDuplicate, nil
	}
	if c.running < c.max {
		c.running++
		c.trackLocked(id)
		return coalesceStart, nil
	}
	if c.pending != nil && id != "" && c.pending.key == id {
		// Redelivery of the pending message: keep the fresh copy.
		c.pending = item
		return coalesceRefreshed, nil
	}
	if c.pending != nil && item.seq < c.pending.seq {
		// Redelivery of a message that arrived before the pending one
		// (e.g. its run failed): it must not replace the newer one.
		return coalesceStale, item
	}
	dropped = c.pending
	c.pending = item
	return coalesceHeld, dropped
}

// next reports that processing of finished has completed. If a pending item
// exists, it is returned and the slot is kept for it; otherwise the slot is
// released. When abandon is true (shutdown), the pending item is not started:
// it is returned as abandoned and the slot is released.
func (c *coalescer) next(finished *coalesceItem, abandon bool) (nxt, abandoned *coalesceItem) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.untrackLocked(finished.key)
	p := c.pending
	c.pending = nil
	if p == nil || abandon {
		c.running--
		return nil, p
	}
	c.trackLocked(p.key)
	return p, nil
}

func (c *coalescer) trackLocked(id string) {
	if id != "" {
		c.inflight[id]++
	}
}

func (c *coalescer) untrackLocked(id string) {
	if id == "" {
		return
	}
	if c.inflight[id] <= 1 {
		delete(c.inflight, id)
	} else {
		c.inflight[id]--
	}
}
