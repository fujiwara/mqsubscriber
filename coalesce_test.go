package subscriber

import (
	"testing"
)

func newTestCoalesceItem(t *testing.T, key string) *coalesceItem {
	t.Helper()
	return &coalesceItem{ctx: t.Context(), qmsg: &QueueMessage{ID: key}, key: key}
}

func TestCoalescerKeepsLatestPending(t *testing.T) {
	c := newCoalescer(1)
	first := newTestCoalesceItem(t, "1")
	second := newTestCoalesceItem(t, "2")
	third := newTestCoalesceItem(t, "3")

	if res, _ := c.offer(first); res != coalesceStart {
		t.Fatalf("first: expected coalesceStart, got %v", res)
	}
	if res, superseded := c.offer(second); res != coalesceHeld || superseded != nil {
		t.Fatalf("second: expected coalesceHeld without superseded, got %v %v", res, superseded)
	}
	if res, superseded := c.offer(third); res != coalesceHeld || superseded != second {
		t.Fatalf("third: expected coalesceHeld superseding second, got %v %v", res, superseded)
	}

	nxt, abandoned := c.next(first, false)
	if nxt != third || abandoned != nil {
		t.Fatalf("expected third to run next, got %v %v", nxt, abandoned)
	}
	// The slot is kept by third: a new message must be held, not started.
	fourth := newTestCoalesceItem(t, "4")
	if res, _ := c.offer(fourth); res != coalesceHeld {
		t.Fatalf("fourth: expected coalesceHeld, got %v", res)
	}
	if nxt, _ := c.next(third, false); nxt != fourth {
		t.Fatalf("expected fourth to run next, got %v", nxt)
	}
	if nxt, abandoned := c.next(fourth, false); nxt != nil || abandoned != nil {
		t.Fatalf("expected nothing pending, got %v %v", nxt, abandoned)
	}
	// The slot is released now.
	if res, _ := c.offer(newTestCoalesceItem(t, "5")); res != coalesceStart {
		t.Fatalf("fifth: expected coalesceStart, got %v", res)
	}
}

func TestCoalescerMaxConcurrency(t *testing.T) {
	c := newCoalescer(2)
	a, b := newTestCoalesceItem(t, "a"), newTestCoalesceItem(t, "b")
	for _, item := range []*coalesceItem{a, b} {
		if res, _ := c.offer(item); res != coalesceStart {
			t.Fatalf("%s: expected coalesceStart, got %v", item.key, res)
		}
	}
	p := newTestCoalesceItem(t, "p")
	if res, _ := c.offer(p); res != coalesceHeld {
		t.Fatalf("expected coalesceHeld, got %v", res)
	}
	if nxt, _ := c.next(b, false); nxt != p {
		t.Fatalf("expected pending to run when any slot is freed, got %v", nxt)
	}
}

func TestCoalescerRedelivery(t *testing.T) {
	c := newCoalescer(1)
	running := newTestCoalesceItem(t, "1")
	c.offer(running)

	// Redelivery of the in-flight message is ignored.
	if res, _ := c.offer(newTestCoalesceItem(t, "1")); res != coalesceDuplicate {
		t.Fatalf("expected coalesceDuplicate, got %v", res)
	}

	// Redelivery of the pending message replaces it without superseding.
	c.offer(newTestCoalesceItem(t, "2"))
	fresh := newTestCoalesceItem(t, "2")
	if res, dropped := c.offer(fresh); res != coalesceRefreshed || dropped != nil {
		t.Fatalf("expected coalesceRefreshed without dropped, got %v %v", res, dropped)
	}
	if nxt, _ := c.next(running, false); nxt != fresh {
		t.Fatalf("expected the fresh copy to run next, got %v", nxt)
	}
	// After the first one finished, the same key is accepted again.
	if res, _ := c.offer(newTestCoalesceItem(t, "1")); res != coalesceHeld {
		t.Fatalf("expected coalesceHeld, got %v", res)
	}
}

func TestCoalescerEmptyKeyIsNotDeduplicated(t *testing.T) {
	c := newCoalescer(1)
	c.offer(newTestCoalesceItem(t, ""))
	first := newTestCoalesceItem(t, "")
	if res, _ := c.offer(first); res != coalesceHeld {
		t.Fatalf("expected coalesceHeld, got %v", res)
	}
	if res, superseded := c.offer(newTestCoalesceItem(t, "")); res != coalesceHeld || superseded != first {
		t.Fatalf("expected coalesceHeld superseding first, got %v %v", res, superseded)
	}
}

func TestCoalescerAbandonOnShutdown(t *testing.T) {
	c := newCoalescer(1)
	running := newTestCoalesceItem(t, "1")
	pending := newTestCoalesceItem(t, "2")
	c.offer(running)
	c.offer(pending)

	nxt, abandoned := c.next(running, true)
	if nxt != nil || abandoned != pending {
		t.Fatalf("expected pending to be abandoned, got %v %v", nxt, abandoned)
	}
	if res, _ := c.offer(newTestCoalesceItem(t, "3")); res != coalesceStart {
		t.Fatalf("expected the slot to be released, got %v", res)
	}
}

func TestTotalMaxConcurrency(t *testing.T) {
	cfg := &Config{Handlers: []HandlerConfig{
		{MaxConcurrency: 2},
		{MaxConcurrency: 1, CoalesceOnFull: true}, // +2: the pending message and its successor
		{MaxConcurrency: 3, RejectOnFull: true},   // +1: the message to reject
	}}
	if got := totalMaxConcurrency(cfg); got != 9 {
		t.Errorf("expected prefetch 9, got %d", got)
	}
}

func TestCoalescerStaleRedeliveryDoesNotSupersede(t *testing.T) {
	c := newCoalescer(1)
	// "a" ran and failed: it is left unacked and will be redelivered later.
	a := newTestCoalesceItem(t, "a")
	c.offer(a)
	c.next(a, false)

	running := newTestCoalesceItem(t, "c")
	latest := newTestCoalesceItem(t, "d")
	c.offer(running)
	c.offer(latest)

	// The redelivered "a" is older than the pending "d": it is dropped.
	redelivered := newTestCoalesceItem(t, "a")
	if res, dropped := c.offer(redelivered); res != coalesceStale || dropped != redelivered {
		t.Fatalf("expected coalesceStale dropping the redelivery, got %v %v", res, dropped)
	}
	if nxt, _ := c.next(running, false); nxt != latest {
		t.Fatalf("expected the latest message to run next, got %v", nxt)
	}
}
