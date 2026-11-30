package subscriber

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/fujiwara/mqbridge"
	retry "github.com/shogo82148/go-retry/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// publishRetryPolicy is the shared retry policy for queue publishes
// (both response publishing and the publish subcommand).
// 3 attempts with sleeps of 1s and 2s between them.
// Declared as var so tests can swap it to keep runs fast.
var publishRetryPolicy = &retry.Policy{
	MinDelay: 1 * time.Second,
	MaxDelay: 4 * time.Second,
	MaxCount: 3,
}

// App holds the application state.
type App struct {
	config   *Config
	handlers []*Handler
	reqQueue QueueClient
	resQueue QueueClient
	metrics  *Metrics
	tracer   trace.Tracer
	wg       sync.WaitGroup
}

// New creates a new App from a config.
func New(ctx context.Context, cfg *Config) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	m, err := newMetrics()
	if err != nil {
		return nil, fmt.Errorf("failed to create metrics: %w", err)
	}

	reqQueue, resQueue, err := newQueueClients(cfg)
	if err != nil {
		return nil, err
	}

	var handlers []*Handler
	for _, hc := range cfg.Handlers {
		logger := slog.Default()
		h, err := NewHandler(hc, logger, m)
		if err != nil {
			return nil, err
		}
		handlers = append(handlers, h)
	}

	m.initCounters(ctx, handlers)

	return &App{
		config:   cfg,
		handlers: handlers,
		reqQueue: reqQueue,
		resQueue: resQueue,
		metrics:  m,
		tracer:   newTracer(),
	}, nil
}

func newQueueClients(cfg *Config) (reqQueue QueueClient, resQueue QueueClient, err error) {
	switch cfg.BackendType() {
	case BackendRabbitMQ:
		prefetch := totalMaxConcurrency(cfg)
		reqQueue = NewRabbitMQReceiver(cfg, prefetch)
		if cfg.hasResponseQueue() {
			resQueue = NewRabbitMQPublisher(cfg)
		}
	default:
		timeout := cfg.SimpleMQ.GetTimeout()
		reqQueue, err = NewSimpleMQReceiver(cfg.SMQRequest.APIURL, cfg.SMQRequest.APIKey, cfg.SMQRequest.Queue, timeout)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create request queue client: %w", err)
		}
		if cfg.hasResponseQueue() {
			resQueue, err = NewSimpleMQPublisher(cfg.SMQResponse.APIURL, cfg.SMQResponse.APIKey, cfg.SMQResponse.Queue, timeout)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to create response queue client: %w", err)
			}
		}
	}
	return reqQueue, resQueue, nil
}

// totalMaxConcurrency returns the sum of max_concurrency across all handlers,
// used as the RabbitMQ prefetch count, plus extra slots for handlers that must
// receive a message while all their slots hold unacked ones:
// reject_on_full counts one more (the message to reject), coalesce_on_full
// counts two more (the pending message held unacked and the one superseding it).
func totalMaxConcurrency(cfg *Config) int {
	total := 0
	for _, h := range cfg.Handlers {
		total += h.GetMaxConcurrency()
		switch {
		case h.RejectOnFull:
			total++
		case h.CoalesceOnFull:
			total += 2
		}
	}
	return total
}

// Run starts the subscriber loop.
func (a *App) Run(ctx context.Context) error {
	logAttrs := []any{
		"backend", a.config.BackendType(),
		"request_queue", a.config.RequestQueue,
		"handlers", len(a.handlers),
		"drop_unmatched", a.config.DropUnmatched,
	}
	if a.config.ResponseQueue != "" {
		logAttrs = append(logAttrs, "response_queue", a.config.ResponseQueue)
	}
	slog.Info("starting subscriber", logAttrs...)

	switch a.config.BackendType() {
	case BackendRabbitMQ:
		return a.runPushLoop(ctx)
	default:
		return a.runPollLoop(ctx)
	}
}

// runPollLoop runs the SimpleMQ polling loop with ticker-based drain.
func (a *App) runPollLoop(ctx context.Context) error {
	interval := a.config.SMQRequest.GetPollingInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return a.shutdown()
		case <-ticker.C:
			a.drainQueue(ctx)
		}
	}
}

// runPushLoop runs the RabbitMQ push-based receive loop.
// Receive blocks until a message arrives or context is cancelled.
func (a *App) runPushLoop(ctx context.Context) error {
	for {
		_, err := a.poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return a.shutdown()
			}
			slog.Error("receive error", "error", err)
			// Continue; RabbitMQReceiver will reconnect on next Receive call.
		}
	}
}

func (a *App) shutdown() error {
	slog.Info("stopping subscriber, waiting for in-flight handlers")
	a.wg.Wait()
	slog.Info("subscriber stopped")
	return nil
}

// drainQueue polls repeatedly until the queue is empty or an error occurs.
func (a *App) drainQueue(ctx context.Context) {
	for {
		n, err := a.poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				slog.Debug("poll interrupted by context cancellation", "error", err)
			} else {
				slog.Error("poll error", "error", err)
			}
			return
		}
		if n == 0 {
			return
		}
	}
}

func (a *App) poll(ctx context.Context) (int, error) {
	qmsg, err := a.reqQueue.Receive(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to receive message: %w", err)
	}
	if qmsg == nil {
		return 0, nil
	}

	// Use non-cancellable context for all message processing so that
	// in-flight work (command execution, response publish, request delete)
	// completes even during shutdown.
	msgCtx := context.WithoutCancel(ctx)
	msgCtx = contextWithMessageID(msgCtx, qmsg.ID)

	// Invalid message (decode failed): ack and skip
	if qmsg.Message == nil {
		a.ackMessage(msgCtx, qmsg)
		return 1, nil
	}

	a.metrics.messagesReceived.Add(msgCtx, 1)

	// Check response chain depth to prevent infinite loops
	if a.exceedsResponseChain(qmsg.Message) {
		dropCtx := extractTraceContext(msgCtx, qmsg.Message.Headers)
		_, span := a.tracer.Start(dropCtx, "mqsubscriber.response_chain_dropped",
			trace.WithAttributes(
				attribute.String("message_id", qmsg.ID),
				attribute.String("responded", qmsg.Message.Headers[HeaderResponseChain]),
				attribute.Int("max_response_chain", a.config.MaxResponseChain),
			),
		)
		span.SetStatus(codes.Error, "response chain limit reached")
		span.End()
		slog.WarnContext(msgCtx, "dropping message: response chain limit reached",
			"responded", qmsg.Message.Headers[HeaderResponseChain],
			"max_response_chain", a.config.MaxResponseChain,
		)
		a.metrics.messagesDropped.Add(msgCtx, 1)
		a.ackMessage(msgCtx, qmsg)
		return 1, nil
	}

	handler := a.findHandler(qmsg.Message)
	if handler == nil {
		if a.config.DropUnmatched {
			slog.WarnContext(msgCtx, "no matching handler, dropping message",
				"headers", qmsg.Message.Headers,
			)
			a.metrics.messagesDropped.Add(msgCtx, 1)
			a.ackMessage(msgCtx, qmsg)
		} else {
			slog.WarnContext(msgCtx, "no matching handler, nacking message",
				"headers", qmsg.Message.Headers,
			)
			a.metrics.messagesUnmatched.Add(msgCtx, 1)
			a.nackMessage(msgCtx, qmsg)
		}
		return 1, nil
	}

	if handler.blocking {
		a.handleMessage(msgCtx, handler, qmsg)
	} else if handler.coalescer != nil {
		a.dispatchCoalesced(ctx, msgCtx, handler, qmsg)
	} else {
		// Acquire semaphore before spawning goroutine.
		// Blocks until a slot is free; returns ErrSlotFull immediately if reject_on_full is set
		// and max_concurrency is reached.
		if err := handler.Acquire(ctx); err != nil {
			if errors.Is(err, ErrSlotFull) {
				a.rejectFullMessage(msgCtx, handler, qmsg)
				return 1, nil
			}
			return 0, err // context cancelled
		}
		a.wg.Go(func() {
			defer handler.Release()
			a.handleMessage(msgCtx, handler, qmsg)
		})
	}
	return 1, nil
}

// dispatchCoalesced dispatches a message to a coalesce_on_full handler.
// If a slot is free the message is processed in a goroutine. Otherwise it is
// held (unacked) as the single pending message, superseding (acking) any older
// pending one; the goroutine that frees a slot processes it next. A redelivered
// message older than the pending one is acked instead of replacing it.
// ctx is the cancellable context used to detect shutdown.
func (a *App) dispatchCoalesced(ctx, msgCtx context.Context, handler *Handler, qmsg *QueueMessage) {
	item := &coalesceItem{ctx: msgCtx, qmsg: qmsg}
	if a.config.BackendType() == BackendSimpleMQ {
		// SimpleMQ redelivers unacked messages after the visibility timeout
		// with the same ID. RabbitMQ delivery tags are per-channel and are
		// not redelivered while the channel is alive, so they are not used.
		item.key = qmsg.ID
	}
	res, dropped := handler.coalescer.offer(item)
	if dropped != nil {
		handler.logger.InfoContext(dropped.ctx, "message superseded by a newer one, dropping")
		a.metrics.messagesCoalesced.Add(dropped.ctx, 1, metric.WithAttributeSet(handler.attrs))
		a.ackMessage(dropped.ctx, dropped.qmsg)
	}
	switch res {
	case coalesceDuplicate:
		handler.logger.DebugContext(msgCtx, "message is already being processed, ignoring redelivery")
	case coalesceRefreshed:
		handler.logger.DebugContext(msgCtx, "pending message redelivered, still pending")
	case coalesceStale:
		// Disposed of above.
	case coalesceHeld:
		handler.logger.InfoContext(msgCtx, "handler at max_concurrency, holding message as pending",
			"max_concurrency", handler.maxConcurrency)
	case coalesceStart:
		a.wg.Go(func() {
			for cur := item; cur != nil; {
				a.handleMessage(cur.ctx, handler, cur.qmsg)
				var abandoned *coalesceItem
				cur, abandoned = handler.coalescer.next(cur, ctx.Err() != nil)
				if abandoned != nil {
					// Left unacked so that it is redelivered after restart.
					handler.logger.WarnContext(abandoned.ctx, "shutting down, pending message left unprocessed")
				}
			}
		})
	}
}

// rejectFullMessage handles a message when the handler is at max_concurrency
// and reject_on_full is enabled. Disposition follows the top-level drop_unmatched:
// drop_unmatched=true acks (drops) the message; otherwise nacks it.
func (a *App) rejectFullMessage(ctx context.Context, handler *Handler, qmsg *QueueMessage) {
	dropCtx := extractTraceContext(ctx, qmsg.Message.Headers)
	_, span := a.tracer.Start(dropCtx, "mqsubscriber.handler_rejected",
		trace.WithAttributes(
			attribute.String("handler", handler.name),
			attribute.String("message_id", qmsg.ID),
			attribute.Int("max_concurrency", handler.maxConcurrency),
			attribute.Bool("drop_unmatched", a.config.DropUnmatched),
		),
	)
	span.SetStatus(codes.Error, "handler at max_concurrency")
	span.End()

	a.metrics.messagesRejected.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))

	if a.config.DropUnmatched {
		handler.logger.WarnContext(ctx, "handler at max_concurrency, dropping message",
			"max_concurrency", handler.maxConcurrency)
		a.ackMessage(ctx, qmsg)
	} else {
		handler.logger.WarnContext(ctx, "handler at max_concurrency, nacking message",
			"max_concurrency", handler.maxConcurrency)
		a.nackMessage(ctx, qmsg)
	}
}

// exceedsResponseChain returns true if the message's response chain count
// has reached or exceeded the configured max_response_chain limit.
func (a *App) exceedsResponseChain(msg *mqbridge.Message) bool {
	v, ok := msg.Headers[HeaderResponseChain]
	if !ok {
		return false
	}
	count, err := strconv.Atoi(v)
	if err != nil {
		return false
	}
	return count > a.config.MaxResponseChain
}

func (a *App) findHandler(msg *mqbridge.Message) *Handler {
	for _, h := range a.handlers {
		if h.Match(msg) {
			return h
		}
	}
	return nil
}

func (a *App) handleMessage(ctx context.Context, handler *Handler, qmsg *QueueMessage) {
	msg := qmsg.Message

	// Extract trace context from message headers (traceparent or rabbitmq.header.traceparent)
	ctx = extractTraceContext(ctx, msg.Headers)

	ctx, span := a.tracer.Start(ctx, "mqsubscriber.handle_message",
		trace.WithAttributes(
			attribute.String("handler", handler.name),
			attribute.String("message_id", qmsg.ID),
			attribute.Bool("blocking", handler.blocking),
		),
		trace.WithAttributes(headerAttributes("request.header.", msg.Headers)...),
	)
	defer span.End()

	handler.logger.InfoContext(ctx, "handling message")
	handler.logHandlerMessage(ctx, msg)

	result := handler.Execute(ctx, msg)

	switch {
	case result.Err != nil && handler.shouldIgnoreResponse(result):
		// response_ignore matched: suppress response, delete message
		handler.logger.InfoContext(ctx, "response ignored by exit code",
			"exit_code", result.ExitCode, "elapsed", result.Elapsed)

	case result.Err != nil && !handler.response:
		// fire-and-forget failure: check circuit breaker, then nack or drop
		span.RecordError(result.Err)
		span.SetStatus(codes.Error, "command execution failed")
		handler.logger.ErrorContext(ctx, "command execution failed. no response will be sent since response mode is disabled",
			"error", result.Err, "exit_code", result.ExitCode, "elapsed", result.Elapsed)
		a.metrics.messageErrors.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))
		a.metrics.messagesProcessed.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))
		key := messageKey(qmsg)
		if handler.shouldCircuitBreak(key) {
			handler.logger.WarnContext(ctx, "circuit breaker triggered, dropping message",
				"threshold", handler.circuitBreaker.threshold)
			span.SetAttributes(attribute.Bool("circuit_breaker.triggered", true))
			a.metrics.messagesCircuitBroken.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))
			a.ackMessage(ctx, qmsg)
		} else {
			a.nackMessage(ctx, qmsg)
		}
		return

	case result.Err != nil && handler.response:
		// response mode failure: send error response, then delete
		handler.logger.ErrorContext(ctx, "command execution failed, sending error response",
			"error", result.Err, "exit_code", result.ExitCode, "elapsed", result.Elapsed)
		a.metrics.messageErrors.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))
		resp := handler.buildResponse(msg, tailBytes(result.Stderr, maxErrorBodySize), "error", result.ExitCode)
		a.publishResponse(ctx, span, handler, resp)

	case handler.response:
		// response mode success: send success response, then delete
		handler.logger.InfoContext(ctx, "command execution succeeded, sending success response",
			"elapsed", result.Elapsed)
		resp := handler.buildResponse(msg, result.Stdout, "success", 0)
		a.publishResponse(ctx, span, handler, resp)

	default:
		// fire-and-forget success: just delete
		handler.logger.InfoContext(ctx, "command execution succeeded", "elapsed", result.Elapsed)
		handler.clearCircuitBreaker(messageKey(qmsg))
	}

	a.ackMessage(ctx, qmsg)
	a.metrics.messagesProcessed.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))
	handler.logger.InfoContext(ctx, "message processed")
}

// publishResponse injects trace context and publishes a response message with
// retry. After exhausting all retries, it logs the error so the caller
// proceeds to ack the request message (preventing command re-execution on
// redelivery).
func (a *App) publishResponse(ctx context.Context, span trace.Span, handler *Handler, resp *mqbridge.Message) {
	injectTraceContext(ctx, resp.Headers)
	var lastErr error
	var attempt int
	retrier := publishRetryPolicy.Start(ctx)
	for retrier.Continue() {
		attempt++
		if err := a.publishResult(ctx, resp); err != nil {
			lastErr = err
			if attempt < publishRetryPolicy.MaxCount {
				handler.logger.InfoContext(ctx, "response publish failed, retrying",
					"attempt", attempt, "error", err)
			}
			continue
		}
		return
	}
	// All retries exhausted: record error but proceed to ack.
	// retrier.Err() returns ctx error if the loop exited due to cancellation;
	// otherwise fall back to the last publish error.
	if err := retrier.Err(); err != nil && lastErr == nil {
		lastErr = err
	}
	span.RecordError(lastErr)
	span.SetStatus(codes.Error, "failed to publish result after retries")
	handler.logger.ErrorContext(ctx, "failed to publish result after retries, deleting message",
		"error", lastErr, "retries", publishRetryPolicy.MaxCount)
	a.metrics.messageErrors.Add(ctx, 1, metric.WithAttributeSet(handler.attrs))
}

func (a *App) publishResult(ctx context.Context, msg *mqbridge.Message) error {
	ctx, span := a.tracer.Start(ctx, "mqsubscriber.publish",
		trace.WithAttributes(
			attribute.String("message_id", messageIDFromContext(ctx)),
			attribute.String("queue", a.config.ResponseQueue),
		),
		trace.WithAttributes(headerAttributes("response.header.", msg.Headers)...),
	)
	defer span.End()

	if err := a.resQueue.Publish(ctx, msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to publish message")
		return err
	}
	return nil
}

func (a *App) ackMessage(ctx context.Context, qmsg *QueueMessage) {
	if err := a.reqQueue.Ack(ctx, qmsg); err != nil {
		slog.ErrorContext(ctx, "failed to ack message", "error", err)
	}
}

func (a *App) nackMessage(ctx context.Context, qmsg *QueueMessage) {
	if err := a.reqQueue.Nack(ctx, qmsg); err != nil {
		slog.ErrorContext(ctx, "failed to nack message", "error", err)
	}
}
