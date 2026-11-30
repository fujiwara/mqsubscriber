package subscriber

import (
	"context"
	"sync"
)

// coalesceItem is a message tracked by a coalescer, with the context to process it in.
type coalesceItem struct {
	ctx  context.Context
	qmsg *QueueMessage
	// key identifies the message across redeliveries. Empty when the backend
	// has no such identifier; redeliveries are then not detected.
	key string
}

type coalesceResult int

const (
	// coalesceStart means a slot was acquired; the caller must process the item
	// and then call next() until it returns no further item.
	coalesceStart coalesceResult = iota
	// coalesceHeld means all slots are busy and the item is now the pending one.
	coalesceHeld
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
}

func newCoalescer(maxConcurrency int) *coalescer {
	return &coalescer{
		max:      maxConcurrency,
		inflight: make(map[string]int),
	}
}

// offer hands a newly received message to the coalescer.
// When the result is coalesceHeld, superseded is the previously pending item
// that was replaced (nil if there was none, or if item is a redelivery of the
// pending message itself). The caller must dispose of the superseded item.
func (c *coalescer) offer(item *coalesceItem) (res coalesceResult, superseded *coalesceItem) {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := item.key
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
		return coalesceHeld, nil
	}
	superseded = c.pending
	c.pending = item
	return coalesceHeld, superseded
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
