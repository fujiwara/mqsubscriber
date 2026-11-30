package subscriber

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fujiwara/mqbridge"
	amqp "github.com/rabbitmq/amqp091-go"
)

const testRabbitMQURL = "amqp://guest:guest@localhost:5672/"

// requireRabbitMQ returns a RabbitMQ AMQP URL if available.
// In CI, fails the test if RabbitMQ is not reachable.
// Locally, skips the test.
func requireRabbitMQ(t *testing.T) string {
	t.Helper()
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		url = testRabbitMQURL
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("RabbitMQ required in CI: %v", err)
		}
		t.Skipf("RabbitMQ not available, skipping: %v", err)
	}
	conn.Close()
	return url
}

func publishToRabbitMQ(t *testing.T, url, exchange, routingKey string, body []byte, headers map[string]string) {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("failed to open channel: %v", err)
	}
	defer ch.Close()

	amqpHeaders := make(amqp.Table)
	for k, v := range headers {
		amqpHeaders[k] = v
	}
	err = ch.PublishWithContext(context.Background(), exchange, routingKey, false, false, amqp.Publishing{
		Headers:      amqpHeaders,
		Body:         body,
		DeliveryMode: amqp.Persistent,
	})
	if err != nil {
		t.Fatalf("failed to publish: %v", err)
	}
}

func consumeFromRabbitMQ(t *testing.T, url, queue string, timeout time.Duration) *mqbridge.Message {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("failed to open channel: %v", err)
	}
	defer ch.Close()

	// Declare queue in case it doesn't exist yet
	ch.QueueDeclare(queue, true, false, false, false, nil)

	msgs, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("failed to consume: %v", err)
	}

	select {
	case d := <-msgs:
		return messageFromDelivery(d)
	case <-time.After(timeout):
		return nil
	}
}

// newTestRMQConfig creates a RabbitMQ Config for testing.
func newTestRMQConfig(url, reqQueue, resQueue string, reqExchange string, routingKeys []string, handlers []HandlerConfig) *Config {
	cfg := &Config{
		RabbitMQ:      &RabbitMQConfig{URL: url},
		RequestQueue:  reqQueue,
		ResponseQueue: resQueue,
		RMQRequest: &RMQRequestConfig{
			Queue:        reqQueue,
			Exchange:     reqExchange,
			ExchangeType: "direct",
			RoutingKey:   RoutingKeys(routingKeys),
		},
		RMQResponse: &RMQResponseConfig{
			Queue: resQueue,
		},
		Handlers: handlers,
	}
	return cfg
}

func TestRabbitMQBlockingHandler(t *testing.T) {
	url := requireRabbitMQ(t)
	ctx := t.Context()

	reqExchange := uniqueName("req-exchange")
	reqQueue := uniqueName("req-rmq")
	resQueue := uniqueName("res-rmq")

	cfg := newTestRMQConfig(url, reqQueue, resQueue, reqExchange, []string{"echo"}, []HandlerConfig{
		{
			Name:     "echo",
			Match:    map[string]string{"rabbitmq.routing_key": "echo"},
			Command:  []string{"cat"},
			Timeout:  "5s",
			Blocking: true,
			Response: true,
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	appCtx, appCancel := context.WithCancel(ctx)
	defer appCancel()

	go app.Run(appCtx)
	time.Sleep(500 * time.Millisecond)

	testBody := fmt.Sprintf("rabbitmq-test-%d", time.Now().UnixNano())
	publishToRabbitMQ(t, url, reqExchange, "echo", []byte(testBody), nil)

	received := consumeFromRabbitMQ(t, url, resQueue, 10*time.Second)
	appCancel()

	if received == nil {
		t.Fatal("expected response message, got nil")
	}
	if string(received.Body) != testBody {
		t.Errorf("body: expected %q, got %q", testBody, string(received.Body))
	}
}

func TestRabbitMQNonBlockingHandler(t *testing.T) {
	url := requireRabbitMQ(t)
	ctx := t.Context()

	reqExchange := uniqueName("req-exchange")
	reqQueue := uniqueName("req-rmq-nb")
	resQueue := uniqueName("res-rmq-nb")

	cfg := newTestRMQConfig(url, reqQueue, resQueue, reqExchange, []string{"upper"}, []HandlerConfig{
		{
			Name:           "upper",
			Match:          map[string]string{"rabbitmq.routing_key": "upper"},
			Command:        []string{"tr", "a-z", "A-Z"},
			Timeout:        "5s",
			Blocking:       false,
			MaxConcurrency: 3,
			Response:       true,
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	appCtx, appCancel := context.WithCancel(ctx)
	defer appCancel()

	go app.Run(appCtx)
	time.Sleep(500 * time.Millisecond)

	publishToRabbitMQ(t, url, reqExchange, "upper", []byte("hello"), nil)

	received := consumeFromRabbitMQ(t, url, resQueue, 10*time.Second)
	appCancel()

	if received == nil {
		t.Fatal("expected response message, got nil")
	}
	if string(received.Body) != "HELLO" {
		t.Errorf("body: expected %q, got %q", "HELLO", string(received.Body))
	}
}

func TestRabbitMQCommandFailure(t *testing.T) {
	url := requireRabbitMQ(t)
	ctx := t.Context()

	reqExchange := uniqueName("req-exchange")
	reqQueue := uniqueName("req-rmq-fail")
	resQueue := uniqueName("res-rmq-fail")

	cfg := newTestRMQConfig(url, reqQueue, resQueue, reqExchange, []string{"fail"}, []HandlerConfig{
		{
			Name:     "fail",
			Match:    map[string]string{"rabbitmq.routing_key": "fail"},
			Command:  []string{"false"},
			Timeout:  "5s",
			Blocking: true,
			Response: true,
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	appCtx, appCancel := context.WithCancel(ctx)
	defer appCancel()

	go app.Run(appCtx)
	time.Sleep(500 * time.Millisecond)

	publishToRabbitMQ(t, url, reqExchange, "fail", []byte("fail"), nil)

	received := consumeFromRabbitMQ(t, url, resQueue, 10*time.Second)
	appCancel()

	if received == nil {
		t.Fatal("expected error response, got nil")
	}
	// Check x-status header (direct, since no reply_to)
	if received.Headers["rabbitmq.header.x-status"] != "error" {
		t.Errorf("x-status: expected %q, got headers %v", "error", received.Headers)
	}
}

// rabbitMQQueueDepth returns the number of ready messages in the queue.
func rabbitMQQueueDepth(t *testing.T, url, queue string) int {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("failed to open channel: %v", err)
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("failed to inspect queue: %v", err)
	}
	return q.Messages
}

func TestRabbitMQCoalesceOnFull(t *testing.T) {
	url := requireRabbitMQ(t)

	reqExchange := uniqueName("req-exchange")
	reqQueue := uniqueName("req-rmq-coalesce")
	resQueue := uniqueName("res-rmq-coalesce")
	out := filepath.Join(t.TempDir(), "out")

	cfg := newTestRMQConfig(url, reqQueue, resQueue, reqExchange, []string{"slow"}, []HandlerConfig{
		{
			Name:           "slow",
			Match:          map[string]string{"rabbitmq.routing_key": "slow"},
			Command:        []string{"sh", "-c", `cat >> "$OUT"; echo >> "$OUT"; sleep 1`},
			Timeout:        "5s",
			Blocking:       false,
			MaxConcurrency: 1,
			CoalesceOnFull: true,
			Env:            map[string]string{"OUT": out},
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	appCtx, appCancel := context.WithCancel(t.Context())
	defer appCancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		app.Run(appCtx)
	}()
	time.Sleep(500 * time.Millisecond)

	// All messages arrive while the first one is running.
	for _, body := range []string{"first", "second", "third"} {
		publishToRabbitMQ(t, url, reqExchange, "slow", []byte(body), nil)
	}

	// first (1s) then third (1s).
	if got, want := waitForFileContent(t, out, "first\nthird\n", 20*time.Second), "first\nthird\n"; got != want {
		t.Errorf("expected only the first and the latest message to be processed: got %q, want %q", got, want)
	}
	appCancel()
	<-done
	if n := rabbitMQQueueDepth(t, url, reqQueue); n != 0 {
		t.Errorf("expected request queue to be empty, got %d remaining", n)
	}
}

func TestRabbitMQRejectOnFull(t *testing.T) {
	url := requireRabbitMQ(t)

	reqExchange := uniqueName("req-exchange")
	reqQueue := uniqueName("req-rmq-reject")
	resQueue := uniqueName("res-rmq-reject")
	out := filepath.Join(t.TempDir(), "out")

	cfg := newTestRMQConfig(url, reqQueue, resQueue, reqExchange, []string{"slow"}, []HandlerConfig{
		{
			Name:           "slow",
			Match:          map[string]string{"rabbitmq.routing_key": "slow"},
			Command:        []string{"sh", "-c", `cat >> "$OUT"; echo >> "$OUT"; sleep 1`},
			Timeout:        "5s",
			Blocking:       false,
			MaxConcurrency: 1,
			RejectOnFull:   true,
			Env:            map[string]string{"OUT": out},
		},
	})
	cfg.DropUnmatched = true

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	appCtx, appCancel := context.WithCancel(t.Context())
	defer appCancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		app.Run(appCtx)
	}()
	time.Sleep(500 * time.Millisecond)

	// second and third arrive while first is running and must be rejected.
	for _, body := range []string{"first", "second", "third"} {
		publishToRabbitMQ(t, url, reqExchange, "slow", []byte(body), nil)
	}

	waitForFileContent(t, out, "first\n", 20*time.Second)
	// Leave time for a wrongly queued message to start after first finishes.
	time.Sleep(2 * time.Second)
	appCancel()
	<-done

	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("failed to read output: %v", err)
	}
	if want := "first\n"; string(got) != want {
		t.Errorf("expected only the first message to be processed: got %q, want %q", got, want)
	}
	if n := rabbitMQQueueDepth(t, url, reqQueue); n != 0 {
		t.Errorf("expected request queue to be empty (rejected messages acked), got %d remaining", n)
	}
}
