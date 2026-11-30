package subscriber

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fujiwara/mqbridge"
	"github.com/sacloud/sacloud-sdk-go/api/simplemq/apis/v1/message"
	smqmock "github.com/sacloud/sakumock/simplemq"
)

const testAPIKey = "test-api-key"

func TestMain(m *testing.M) {
	ctx := context.Background()
	shutdown, err := setupOTelProviders(ctx)
	if err != nil {
		panic(err)
	}
	code := m.Run()
	shutdown(ctx)
	os.Exit(code)
}

type testSecuritySource struct {
	token string
}

func (s *testSecuritySource) ApiKeyAuth(_ context.Context, _ message.OperationName) (message.ApiKeyAuth, error) {
	return message.ApiKeyAuth{Token: s.token}, nil
}

func newTestSMQClient(t *testing.T, serverURL string) *message.Client {
	t.Helper()
	client, err := message.NewClient(serverURL, &testSecuritySource{token: testAPIKey})
	if err != nil {
		t.Fatalf("failed to create SimpleMQ client: %v", err)
	}
	return client
}

func sendTestMessage(t *testing.T, ctx context.Context, client *message.Client, queue string, msg *mqbridge.Message) {
	t.Helper()
	data, err := mqbridge.MarshalMessage(msg)
	if err != nil {
		t.Fatalf("failed to marshal message: %v", err)
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	_, err = client.SendMessage(ctx,
		&message.SendRequest{Content: message.MessageContent(encoded)},
		message.SendMessageParams{QueueName: message.QueueName(queue)},
	)
	if err != nil {
		t.Fatalf("failed to send to SimpleMQ: %v", err)
	}
}

func receiveTestMessage(t *testing.T, ctx context.Context, client *message.Client, queue string) *mqbridge.Message {
	t.Helper()
	for range 30 {
		time.Sleep(100 * time.Millisecond)
		res, err := client.ReceiveMessage(ctx, message.ReceiveMessageParams{
			QueueName: message.QueueName(queue),
		})
		if err != nil {
			continue
		}
		recvOK, ok := res.(*message.ReceiveMessageOK)
		if !ok || len(recvOK.Messages) == 0 {
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(string(recvOK.Messages[0].Content))
		if err != nil {
			t.Fatalf("failed to decode message: %v", err)
		}
		return mqbridge.UnmarshalMessage(decoded)
	}
	return nil
}

// waitForFileContent polls the file until its content is at least as long as
// want or the timeout expires, and returns the content read last.
func waitForFileContent(t *testing.T, path, want string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got, _ := os.ReadFile(path)
		if len(got) >= len(want) || time.Now().After(deadline) {
			return string(got)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// newTestSMQConfig creates a SimpleMQ Config for testing.
func newTestSMQConfig(apiURL, reqQueue, resQueue string, handlers []HandlerConfig) *Config {
	cfg := &Config{
		SimpleMQ:      &SimpleMQConfig{APIURL: apiURL},
		RequestQueue:  reqQueue,
		ResponseQueue: resQueue,
		SMQRequest: &SMQRequestConfig{
			Queue:           reqQueue,
			APIKey:          testAPIKey,
			APIURL:          apiURL,
			PollingInterval: "100ms",
		},
		SMQResponse: &SMQResponseConfig{
			Queue:  resQueue,
			APIKey: testAPIKey,
			APIURL: apiURL,
		},
		Handlers:         handlers,
		MaxResponseChain: DefaultMaxResponseChain,
	}
	return cfg
}

func TestBlockingHandler(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-blocking")
	resQueue := uniqueName("res-blocking")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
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

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	testBody := fmt.Sprintf("blocking-test-%d", time.Now().UnixNano())
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte(testBody),
		Headers: map[string]string{
			"rabbitmq.routing_key":    "echo",
			"rabbitmq.exchange":       "test-exchange",
			"rabbitmq.reply_to":       "reply-queue",
			"rabbitmq.correlation_id": "corr-123",
		},
	})

	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected response message, got nil")
	}
	if string(received.Body) != testBody {
		t.Errorf("body: expected %q, got %q", testBody, string(received.Body))
	}
	// RPC routing: exchange should be empty, routing_key should be reply_to value
	if received.Headers["rabbitmq.exchange"] != "" {
		t.Errorf("exchange: expected empty, got %q", received.Headers["rabbitmq.exchange"])
	}
	if received.Headers["rabbitmq.routing_key"] != "reply-queue" {
		t.Errorf("routing_key: expected %q, got %q", "reply-queue", received.Headers["rabbitmq.routing_key"])
	}
	if received.Headers["rabbitmq.correlation_id"] != "corr-123" {
		t.Errorf("correlation_id: expected %q, got %q", "corr-123", received.Headers["rabbitmq.correlation_id"])
	}
	if _, ok := received.Headers["rabbitmq.reply_to"]; ok {
		t.Error("reply_to should be removed from response")
	}
}

func TestNonBlockingHandler(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-nonblocking")
	resQueue := uniqueName("res-nonblocking")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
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

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("hello"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "upper",
			"rabbitmq.reply_to":    "reply-queue",
		},
	})

	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected response message, got nil")
	}
	if string(received.Body) != "HELLO" {
		t.Errorf("body: expected %q, got %q", "HELLO", string(received.Body))
	}
}

func TestNoMatchingHandler(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-nomatch")
	resQueue := uniqueName("res-nomatch")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "echo",
			Match:    map[string]string{"rabbitmq.routing_key": "echo"},
			Command:  []string{"cat"},
			Blocking: true,
		},
	})
	cfg.DropUnmatched = true

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	// Send message that doesn't match any handler
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("unmatched"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "unknown",
		},
	})

	// Wait a bit, then verify no response was sent
	time.Sleep(500 * time.Millisecond)
	received := receiveTestMessage(t, ctx, client, resQueue)
	if received != nil {
		t.Errorf("expected no response for unmatched message, got %q", string(received.Body))
	}

	// Verify the request message was deleted (dropped)
	res, err := client.ReceiveMessage(ctx, message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if ok && len(recvOK.Messages) > 0 {
		t.Error("expected request queue to be empty after drop")
	}
}

func TestNoMatchingHandlerNack(t *testing.T) {
	// Use a short visibility timeout so nacked messages become visible again quickly
	srv := smqmock.NewTestServer(smqmock.Config{
		APIKey:            testAPIKey,
		VisibilityTimeout: 500 * time.Millisecond,
	})
	defer srv.Close()

	reqQueue := uniqueName("req-nomatch-nack")
	resQueue := uniqueName("res-nomatch-nack")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "echo",
			Match:    map[string]string{"rabbitmq.routing_key": "echo"},
			Command:  []string{"cat"},
			Blocking: true,
		},
	})
	// DropUnmatched defaults to false — unmatched messages should be nacked (not deleted)
	if cfg.DropUnmatched {
		t.Fatal("expected DropUnmatched to default to false")
	}

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	client := newTestSMQClient(t, srv.TestURL())

	// Send message that doesn't match any handler
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("unmatched-nack"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "unknown",
		},
	})

	go app.Run(ctx)
	// Wait for the message to be received and nacked
	time.Sleep(1 * time.Second)
	cancel()
	// Wait for visibility timeout to expire after the last receive
	time.Sleep(600 * time.Millisecond)

	// After visibility timeout, the nacked message should be available again
	res, err := newTestSMQClient(t, srv.TestURL()).ReceiveMessage(t.Context(), message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if !ok || len(recvOK.Messages) == 0 {
		t.Error("expected unmatched message to remain in queue (nacked, not dropped)")
	}
}

func TestMultipleHandlers(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-multi")
	resQueue := uniqueName("res-multi")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "echo",
			Match:    map[string]string{"rabbitmq.routing_key": "echo"},
			Command:  []string{"cat"},
			Blocking: true,
			Response: true,
		},
		{
			Name:           "upper",
			Match:          map[string]string{"rabbitmq.routing_key": "upper"},
			Command:        []string{"tr", "a-z", "A-Z"},
			Blocking:       false,
			MaxConcurrency: 2,
			Response:       true,
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	// Send echo message
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("hello"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "echo",
			"rabbitmq.reply_to":    "reply-queue",
		},
	})

	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected echo response, got nil")
	}
	if string(received.Body) != "hello" {
		t.Errorf("echo body: expected %q, got %q", "hello", string(received.Body))
	}

	// Send upper message
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("world"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "upper",
			"rabbitmq.reply_to":    "reply-queue",
		},
	})

	received = receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected upper response, got nil")
	}
	if string(received.Body) != "WORLD" {
		t.Errorf("upper body: expected %q, got %q", "WORLD", string(received.Body))
	}
}

func TestCommandFailureResponseTrue(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-fail-res")
	resQueue := uniqueName("res-fail-res")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "fail",
			Match:    map[string]string{"rabbitmq.routing_key": "fail"},
			Command:  []string{"false"},
			Blocking: true,
			Response: true,
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("fail"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "fail",
		},
	})

	// response:true handler should send error response
	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected error response, got nil")
	}
	if received.Headers["x-status"] != "error" {
		t.Errorf("x-status: expected %q, got %q", "error", received.Headers["x-status"])
	}
	if received.Headers["x-exit-code"] != "1" {
		t.Errorf("x-exit-code: expected %q, got %q", "1", received.Headers["x-exit-code"])
	}
}

func TestCommandFailureResponseFalse(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-fail-nores")
	resQueue := uniqueName("res-fail-nores")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "fail",
			Match:    map[string]string{"rabbitmq.routing_key": "fail"},
			Command:  []string{"false"},
			Blocking: true,
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("fail"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "fail",
		},
	})

	// response:false handler should NOT send response on failure
	time.Sleep(500 * time.Millisecond)
	received := receiveTestMessage(t, ctx, client, resQueue)
	if received != nil {
		t.Errorf("expected no response for failed command with response:false, got %q", string(received.Body))
	}
}

func TestResponseIgnoreExitCode(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-ignore")
	resQueue := uniqueName("res-ignore")

	ignoreExitCode := 99
	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "ignore-test",
			Match:    map[string]string{"rabbitmq.routing_key": "ignore"},
			Command:  []string{"sh", "-c", "exit 99"},
			Blocking: true,
			Response: true,
			ResponseIgnore: &ResponseIgnoreConfig{
				ExitCode: &ignoreExitCode,
			},
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("ignore-me"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "ignore",
		},
	})

	// response should be suppressed because exit code matches response_ignore
	time.Sleep(500 * time.Millisecond)
	received := receiveTestMessage(t, ctx, client, resQueue)
	if received != nil {
		t.Errorf("expected no response for ignored exit code, got %q", string(received.Body))
	}

	// request message should be deleted
	res, err := client.ReceiveMessage(ctx, message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if ok && len(recvOK.Messages) > 0 {
		t.Error("expected request queue to be empty after response_ignore")
	}
}

func TestResponseIgnoreExitCodeNonMatch(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-ignore-nomatch")
	resQueue := uniqueName("res-ignore-nomatch")

	ignoreExitCode := 99
	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "ignore-nomatch",
			Match:    map[string]string{"rabbitmq.routing_key": "fail"},
			Command:  []string{"sh", "-c", "exit 98"}, // exits with 98, not 99
			Blocking: true,
			Response: true,
			ResponseIgnore: &ResponseIgnoreConfig{
				ExitCode: &ignoreExitCode,
			},
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("fail"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "fail",
		},
	})

	// exit code 1 != 99, so error response should still be sent
	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected error response for non-matching exit code, got nil")
	}
	if received.Headers["x-status"] != "error" {
		t.Errorf("x-status: expected %q, got %q", "error", received.Headers["x-status"])
	}
}

func TestResponseChainDrop(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-chain-drop")
	resQueue := uniqueName("res-chain-drop")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "echo",
			Match:    map[string]string{"rabbitmq.routing_key": "echo"},
			Command:  []string{"cat"},
			Timeout:  "5s",
			Blocking: true,
			Response: true,
		},
	})
	// Default max_response_chain=0: messages with responded>=1 should be dropped

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	// Send a message with mqsubscriber.responded=1 (simulating a response that looped back)
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("should-be-dropped"),
		Headers: map[string]string{
			"rabbitmq.routing_key":   "echo",
			"mqsubscriber.responded": "1",
		},
	})

	// Send a normal message (no responded header) to verify the subscriber is still processing
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("normal"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "echo",
		},
	})

	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected response for normal message, got nil")
	}
	if string(received.Body) != "normal" {
		t.Errorf("body: expected %q, got %q", "normal", string(received.Body))
	}
	// Verify the response has responded=1
	if received.Headers["mqsubscriber.responded"] != "1" {
		t.Errorf("responded: expected %q, got %q", "1", received.Headers["mqsubscriber.responded"])
	}
}

func TestCircuitBreakerDrop(t *testing.T) {
	// Use a short visibility timeout so nacked messages are redelivered quickly
	srv := smqmock.NewTestServer(smqmock.Config{
		APIKey:            testAPIKey,
		VisibilityTimeout: 300 * time.Millisecond,
	})
	defer srv.Close()

	reqQueue := uniqueName("req-cb")
	resQueue := uniqueName("res-cb")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "fail-cb",
			Match:    map[string]string{"rabbitmq.routing_key": "fail"},
			Command:  []string{"false"},
			Blocking: true,
			CircuitBreaker: &CircuitBreakerConfig{
				MaxErrors: 3,
				TTL:       "1m",
			},
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("will-be-dropped"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "fail",
		},
	})

	// Wait for the message to fail 3 times (nack → redelivery → nack → redelivery → circuit break → ack)
	// Each cycle: receive + execute + nack + visibility_timeout ≈ 300ms+
	// 3 failures should take ~2s with 300ms visibility timeout
	time.Sleep(4 * time.Second)

	// After circuit breaker triggers, the message should be dropped (acked/deleted)
	// Stop the subscriber and wait for visibility timeout to expire
	cancel()
	time.Sleep(600 * time.Millisecond)

	res, err := newTestSMQClient(t, srv.TestURL()).ReceiveMessage(t.Context(), message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if ok && len(recvOK.Messages) > 0 {
		t.Error("expected request queue to be empty after circuit breaker drop")
	}

	// No response should have been sent (response: false)
	received := receiveTestMessage(t, t.Context(), client, resQueue)
	if received != nil {
		t.Errorf("expected no response, got %q", string(received.Body))
	}
}

func TestCircuitBreakerClearOnSuccess(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{
		APIKey:            testAPIKey,
		VisibilityTimeout: 300 * time.Millisecond,
	})
	defer srv.Close()

	reqQueue := uniqueName("req-cb-clear")
	resQueue := uniqueName("res-cb-clear")

	// Command succeeds (cat), so circuit breaker count should stay clear
	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "success-cb",
			Match:    map[string]string{"rabbitmq.routing_key": "ok"},
			Command:  []string{"cat"},
			Blocking: true,
			CircuitBreaker: &CircuitBreakerConfig{
				MaxErrors: 2,
				TTL:       "1m",
			},
		},
	})

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	// Send a message that succeeds — it should be processed and acked normally
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("success"),
		Headers: map[string]string{
			"rabbitmq.routing_key": "ok",
		},
	})

	time.Sleep(1 * time.Second)

	// Verify circuit breaker count was cleared (the handler's circuit breaker should have no entries)
	handler := app.handlers[0]
	if handler.circuitBreaker == nil {
		t.Fatal("expected circuit breaker to be initialized")
	}
	if handler.circuitBreaker.counts.Len() != 0 {
		t.Errorf("expected circuit breaker to have 0 entries after success, got %d", handler.circuitBreaker.counts.Len())
	}

	// Verify the message was acked (queue is empty)
	cancel()
	time.Sleep(600 * time.Millisecond)

	res, err := newTestSMQClient(t, srv.TestURL()).ReceiveMessage(t.Context(), message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if ok && len(recvOK.Messages) > 0 {
		t.Error("expected request queue to be empty after successful processing")
	}
}

func TestRejectOnFullDrop(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{
		APIKey:            testAPIKey,
		VisibilityTimeout: 300 * time.Millisecond,
	})
	defer srv.Close()

	reqQueue := uniqueName("req-reject-drop")
	resQueue := uniqueName("res-reject-drop")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:           "slow",
			Match:          map[string]string{"rabbitmq.routing_key": "slow"},
			Command:        []string{"sleep", "1"},
			Timeout:        "5s",
			Blocking:       false,
			MaxConcurrency: 1,
			RejectOnFull:   true,
		},
	})
	cfg.DropUnmatched = true

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newTestSMQClient(t, srv.TestURL())

	// Two messages sent before app starts so both are immediately available.
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body:    []byte("first"),
		Headers: map[string]string{"rabbitmq.routing_key": "slow"},
	})
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body:    []byte("second"),
		Headers: map[string]string{"rabbitmq.routing_key": "slow"},
	})

	go app.Run(ctx)

	// Wait for first message to finish executing (sleep 1s) plus margin.
	time.Sleep(2 * time.Second)
	cancel()
	// Wait past visibility timeout so any non-acked message would be visible.
	time.Sleep(500 * time.Millisecond)

	res, err := newTestSMQClient(t, srv.TestURL()).ReceiveMessage(t.Context(), message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if ok && len(recvOK.Messages) > 0 {
		t.Errorf("expected request queue to be empty (rejected message acked), got %d remaining", len(recvOK.Messages))
	}
}

func TestRejectOnFullNack(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{
		APIKey:            testAPIKey,
		VisibilityTimeout: 500 * time.Millisecond,
	})
	defer srv.Close()

	reqQueue := uniqueName("req-reject-nack")
	resQueue := uniqueName("res-reject-nack")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:           "slow",
			Match:          map[string]string{"rabbitmq.routing_key": "slow"},
			Command:        []string{"sleep", "1"},
			Timeout:        "5s",
			Blocking:       false,
			MaxConcurrency: 1,
			RejectOnFull:   true,
		},
	})
	// DropUnmatched defaults to false — rejected messages should be nacked (stay in queue).
	if cfg.DropUnmatched {
		t.Fatal("expected DropUnmatched to default to false")
	}

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newTestSMQClient(t, srv.TestURL())

	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body:    []byte("first"),
		Headers: map[string]string{"rabbitmq.routing_key": "slow"},
	})
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body:    []byte("second"),
		Headers: map[string]string{"rabbitmq.routing_key": "slow"},
	})

	go app.Run(ctx)

	// First message will sleep 1s; second message will be rejected before then.
	// Cancel before second message can be redelivered and re-processed.
	time.Sleep(300 * time.Millisecond)
	cancel()
	// Wait for the in-flight first message (sleep 1s) to complete and visibility to expire.
	time.Sleep(2 * time.Second)

	res, err := newTestSMQClient(t, srv.TestURL()).ReceiveMessage(t.Context(), message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	recvOK, ok := res.(*message.ReceiveMessageOK)
	if !ok || len(recvOK.Messages) == 0 {
		t.Error("expected rejected message to remain in queue (nacked, not dropped)")
	}
}

func TestCoalesceOnFull(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{
		APIKey:            testAPIKey,
		VisibilityTimeout: 300 * time.Millisecond, // shorter than the command, to exercise redelivery
	})
	defer srv.Close()

	reqQueue := uniqueName("req-coalesce")
	resQueue := uniqueName("res-coalesce")
	out := filepath.Join(t.TempDir(), "out")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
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

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	client := newTestSMQClient(t, srv.TestURL())

	// All messages are sent before the app starts so they are received in a row.
	for _, body := range []string{"first", "second", "third"} {
		sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
			Body:    []byte(body),
			Headers: map[string]string{"rabbitmq.routing_key": "slow"},
		})
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		app.Run(ctx)
	}()

	// first (1s) then third (1s).
	if got, want := waitForFileContent(t, out, "first\nthird\n", 20*time.Second), "first\nthird\n"; got != want {
		t.Errorf("expected only the first and the latest message to be processed: got %q, want %q", got, want)
	}
	cancel()
	<-done

	res, err := newTestSMQClient(t, srv.TestURL()).ReceiveMessage(t.Context(), message.ReceiveMessageParams{
		QueueName: message.QueueName(reqQueue),
	})
	if err != nil {
		t.Fatalf("failed to check request queue: %v", err)
	}
	if recvOK, ok := res.(*message.ReceiveMessageOK); ok && len(recvOK.Messages) > 0 {
		t.Errorf("expected request queue to be empty, got %d remaining", len(recvOK.Messages))
	}
}

func TestResponseChainAllow(t *testing.T) {
	srv := smqmock.NewTestServer(smqmock.Config{APIKey: testAPIKey})
	defer srv.Close()

	reqQueue := uniqueName("req-chain-allow")
	resQueue := uniqueName("res-chain-allow")

	cfg := newTestSMQConfig(srv.TestURL(), reqQueue, resQueue, []HandlerConfig{
		{
			Name:     "echo",
			Match:    map[string]string{"rabbitmq.routing_key": "echo"},
			Command:  []string{"cat"},
			Timeout:  "5s",
			Blocking: true,
			Response: true,
		},
	})
	cfg.MaxResponseChain = 1 // Allow one chain hop

	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	go app.Run(ctx)
	time.Sleep(200 * time.Millisecond)

	client := newTestSMQClient(t, srv.TestURL())

	// Send a message with responded=1 — should be processed (max_response_chain=2)
	sendTestMessage(t, ctx, client, reqQueue, &mqbridge.Message{
		Body: []byte("chained"),
		Headers: map[string]string{
			"rabbitmq.routing_key":   "echo",
			"mqsubscriber.responded": "1",
		},
	})

	received := receiveTestMessage(t, ctx, client, resQueue)
	if received == nil {
		t.Fatal("expected response for chained message, got nil")
	}
	if string(received.Body) != "chained" {
		t.Errorf("body: expected %q, got %q", "chained", string(received.Body))
	}
	// responded should be incremented to 2
	if received.Headers["mqsubscriber.responded"] != "2" {
		t.Errorf("responded: expected %q, got %q", "2", received.Headers["mqsubscriber.responded"])
	}
}
