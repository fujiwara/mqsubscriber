package subscriber

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/fujiwara/mqbridge"
	"github.com/fujiwara/trabbits/pattern"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// CommandResult holds the output of a command execution.
type CommandResult struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int
	Err      error // non-nil if command failed (non-zero exit or execution error)
	Elapsed  time.Duration
	TimedOut bool // true if the command was terminated due to timeout
}

// Handler matches messages by headers and executes a command.
type Handler struct {
	name            string
	match           map[string]string
	matchPattern    bool // when true, use AMQP topic-style pattern matching
	command         []string
	timeout         time.Duration
	blocking        bool
	response        bool
	responseIgnore  *ResponseIgnoreConfig
	circuitBreaker  *CircuitBreaker
	maxConcurrency  int
	rejectOnFull    bool          // when true, reject (no wait) if max_concurrency is reached
	sem             chan struct{} // semaphore for non-blocking concurrency control
	coalescer       *coalescer    // set when coalesce_on_full is enabled (used instead of sem)
	logger          *slog.Logger
	metrics         *Metrics
	attrs           attribute.Set
	env             map[string]string
	logMessage      string
	logHeaderFields []string
	logBodyFields   []string
}

// NewHandler creates a Handler from config.
func NewHandler(cfg HandlerConfig, logger *slog.Logger, m *Metrics) (*Handler, error) {
	h := &Handler{
		name:            cfg.Name,
		match:           cfg.Match,
		matchPattern:    cfg.MatchPattern,
		command:         cfg.Command,
		timeout:         cfg.GetTimeout(),
		blocking:        cfg.Blocking,
		response:        cfg.Response,
		responseIgnore:  cfg.ResponseIgnore,
		maxConcurrency:  cfg.GetMaxConcurrency(),
		rejectOnFull:    cfg.RejectOnFull,
		logger:          logger.With("handler", cfg.Name),
		metrics:         m,
		env:             cfg.Env,
		logMessage:      cfg.LogMessage,
		logHeaderFields: cfg.LogHeaderFields,
		logBodyFields:   cfg.LogBodyFields,
		attrs: attribute.NewSet(
			attribute.String("handler", cfg.Name),
		),
	}
	switch {
	case h.blocking:
	case cfg.CoalesceOnFull:
		h.coalescer = newCoalescer(h.maxConcurrency)
	default:
		h.sem = make(chan struct{}, h.maxConcurrency)
	}
	if cfg.CircuitBreaker != nil {
		h.circuitBreaker = NewCircuitBreaker(cfg.CircuitBreaker.MaxErrors, cfg.CircuitBreaker.GetTTL())
	}
	return h, nil
}

// Match returns true if all match conditions are satisfied by the message headers.
// When match_pattern is enabled, values are matched using AMQP topic-style patterns
// (* matches one dot-delimited word, # matches zero or more words).
// Otherwise, values must match exactly.
func (h *Handler) Match(msg *mqbridge.Message) bool {
	if msg.Headers == nil {
		return false
	}
	for key, want := range h.match {
		got, ok := msg.Headers[key]
		if !ok {
			return false
		}
		if h.matchPattern {
			if !pattern.Match(got, want) {
				return false
			}
		} else {
			if got != want {
				return false
			}
		}
	}
	return true
}

// Execute runs the command with the message body as stdin and returns the result.
func (h *Handler) Execute(ctx context.Context, msg *mqbridge.Message) *CommandResult {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "mqsubscriber.execute",
		trace.WithAttributes(
			attribute.String("handler", h.name),
			attribute.String("message_id", messageIDFromContext(ctx)),
			attribute.String("command", h.command[0]),
		),
	)
	defer span.End()

	cmdCtx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()

	start := time.Now()

	cmd := exec.CommandContext(cmdCtx, h.command[0], h.command[1:]...)
	setupProcessGroup(cmd)
	cmd.WaitDelay = 30 * time.Second
	cmd.Stdin = bytes.NewReader(msg.Body)

	// Set environment variables: inherit parent process env, overlay handler env, then message headers
	cmd.Env = buildEnv(ctx, h.env, msg.Headers)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	elapsed := time.Since(start)

	h.metrics.commandDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributeSet(h.attrs))

	if stderr.Len() > 0 {
		for line := range strings.SplitSeq(strings.TrimRight(stderr.String(), "\n"), "\n") {
			h.logger.InfoContext(ctx, line)
		}
	}

	timedOut := cmdCtx.Err() == context.DeadlineExceeded

	result := &CommandResult{
		Stdout:   stdout.Bytes(),
		Stderr:   stderr.Bytes(),
		Err:      err,
		Elapsed:  elapsed,
		TimedOut: timedOut,
	}
	if timedOut {
		h.metrics.commandTimeouts.Add(ctx, 1, metric.WithAttributeSet(h.attrs))
		span.SetAttributes(attribute.Bool("command.timed_out", true))
		span.RecordError(err)
		span.SetStatus(codes.Error, "command timed out")
	}
	if err != nil {
		if cmd.ProcessState != nil {
			result.ExitCode = cmd.ProcessState.ExitCode()
		}
		span.SetAttributes(attribute.Int("exit_code", result.ExitCode))
		if !h.shouldIgnoreResponse(result) {
			if stderrTail := tailBytes(result.Stderr, maxErrorBodySize); len(stderrTail) > 0 {
				span.SetAttributes(attribute.String("command.stderr", string(stderrTail)))
			}
			if !timedOut {
				span.RecordError(err)
				span.SetStatus(codes.Error, "command failed")
			}
		}
	}
	return result
}

// ErrSlotFull is returned by Acquire when the handler is at max_concurrency
// and reject_on_full is enabled. The caller must dispose of the message
// (ack or nack) instead of waiting.
var ErrSlotFull = errors.New("handler at max_concurrency")

// Acquire acquires a semaphore slot for non-blocking handlers.
// Blocks until a slot is free, unless reject_on_full is enabled — in which
// case it returns ErrSlotFull immediately when the semaphore is full.
func (h *Handler) Acquire(ctx context.Context) error {
	if h.blocking {
		return nil
	}
	if h.rejectOnFull {
		select {
		case h.sem <- struct{}{}:
			return nil
		default:
			return ErrSlotFull
		}
	}
	select {
	case h.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release releases a semaphore slot for non-blocking handlers.
func (h *Handler) Release() {
	if h.blocking {
		return
	}
	<-h.sem
}

// shouldCircuitBreak records an error for the message key and returns true
// if the circuit breaker threshold has been reached (message should be dropped).
func (h *Handler) shouldCircuitBreak(key string) bool {
	if h.circuitBreaker == nil {
		return false
	}
	return h.circuitBreaker.RecordError(key)
}

// clearCircuitBreaker removes the error count for a message key on success.
func (h *Handler) clearCircuitBreaker(key string) {
	if h.circuitBreaker != nil {
		h.circuitBreaker.Clear(key)
	}
}

// shouldIgnoreResponse returns true if the command result matches the response_ignore condition.
func (h *Handler) shouldIgnoreResponse(result *CommandResult) bool {
	if h.responseIgnore == nil || h.responseIgnore.ExitCode == nil {
		return false
	}
	return result.ExitCode == *h.responseIgnore.ExitCode
}

// buildResponse constructs a response message from the original request.
// It copies headers, applies RPC routing when reply_to is present,
// and sets x-status / x-exit-code headers.
func (h *Handler) buildResponse(req *mqbridge.Message, body []byte, status string, exitCode int) *mqbridge.Message {
	respHeaders := copyHeaders(req.Headers)

	// Determine status header key prefix:
	// If the message came via RabbitMQ (has rabbitmq.exchange header), use
	// "rabbitmq.header." prefix so status headers map to AMQP table entries.
	// Otherwise (SimpleMQ-only), use plain header keys.
	statusKey := "x-status"
	exitCodeKey := "x-exit-code"
	_, isRabbitMQ := req.Headers["rabbitmq.exchange"]
	if isRabbitMQ {
		statusKey = "rabbitmq.header." + statusKey
		exitCodeKey = "rabbitmq.header." + exitCodeKey
	}

	if replyTo := req.Headers["rabbitmq.reply_to"]; replyTo != "" {
		// RPC response routing: route via default exchange to the reply queue
		respHeaders["rabbitmq.exchange"] = ""
		respHeaders["rabbitmq.routing_key"] = replyTo
		delete(respHeaders, "rabbitmq.reply_to")
	} else {
		// Non-RPC: remove request routing headers so the publisher
		// uses its configured response queue instead of routing back
		// to the request exchange.
		delete(respHeaders, "rabbitmq.exchange")
		delete(respHeaders, "rabbitmq.routing_key")
	}

	respHeaders[statusKey] = status
	if exitCode != 0 {
		respHeaders[exitCodeKey] = strconv.Itoa(exitCode)
	}

	// Increment response chain counter for loop detection
	chainCount := 0
	if v, ok := req.Headers[HeaderResponseChain]; ok {
		chainCount, _ = strconv.Atoi(v)
	}
	respHeaders[HeaderResponseChain] = strconv.Itoa(chainCount + 1)

	return &mqbridge.Message{
		Body:    body,
		Headers: respHeaders,
	}
}

// HeaderResponseChain is the header key used to track response chain depth.
// When a response is published, this value is incremented. On receive, if the
// value reaches max_response_chain, the message is dropped to prevent loops.
const HeaderResponseChain = "mqsubscriber.responded"

// maxErrorBodySize is the maximum size of stderr included in error responses.
// Only the last 4KB is kept, as the most relevant error information
// (final error messages, stack traces) typically appears at the end.
const maxErrorBodySize = 4096

// tailBytes returns the last n bytes of b. If b is shorter than n, returns b as-is.
func tailBytes(b []byte, n int) []byte {
	if len(b) <= n {
		return b
	}
	return b[len(b)-n:]
}

// buildEnv constructs the environment variables for a command.
// It starts with the parent process environment, overlays handler-specific env,
// then adds message headers as MQ_HEADER_* variables.
// It also sets TRACEPARENT and TRACESTATE from the span context for W3C trace propagation.
func buildEnv(ctx context.Context, handlerEnv map[string]string, headers map[string]string) []string {
	env := os.Environ()
	for k, v := range handlerEnv {
		env = append(env, k+"="+v)
	}
	replacer := strings.NewReplacer(".", "_", "-", "_")
	for k, v := range headers {
		envKey := "MQ_HEADER_" + strings.ToUpper(replacer.Replace(k))
		env = append(env, envKey+"="+v)
	}
	// Inject W3C Trace Context as environment variables
	carrier := make(headerCarrier)
	propagation.TraceContext{}.Inject(ctx, carrier)
	if v := carrier[headerTraceparent]; v != "" {
		env = append(env, "TRACEPARENT="+v)
	}
	if v := carrier[headerTracestate]; v != "" {
		env = append(env, "TRACESTATE="+v)
	}
	return env
}

// logHandlerMessage logs a custom message with selected header and body fields.
func (h *Handler) logHandlerMessage(ctx context.Context, msg *mqbridge.Message) {
	if h.logMessage == "" {
		return
	}
	var attrs []any
	for _, field := range h.logHeaderFields {
		if v, ok := msg.Headers[field]; ok {
			attrs = append(attrs, "header."+field, v)
		}
	}
	if len(h.logBodyFields) > 0 {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			h.logger.WarnContext(ctx, "failed to parse message body as JSON for log_body_fields",
				"error", err)
		} else {
			for _, field := range h.logBodyFields {
				if v, ok := body[field]; ok {
					attrs = append(attrs, "body."+field, v)
				}
			}
		}
	}
	h.logger.InfoContext(ctx, h.logMessage, attrs...)
}

func copyHeaders(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	dst := make(map[string]string, len(src))
	maps.Copy(dst, src)
	return dst
}
