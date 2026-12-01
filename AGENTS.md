# mqsubscriber

MQ subscriber daemon that receives messages from SAKURA Cloud SimpleMQ or RabbitMQ, dispatches them to external commands based on header matching, and optionally publishes results back to a response queue. Designed to work with [mqbridge](https://github.com/fujiwara/mqbridge).

User-facing behavior and configuration are documented in `README.md`. This file only records what cannot be read off the code.

## Build & Test

```bash
go build ./cmd/mqsubscriber
go test -v -race ./...
```

- SimpleMQ tests need no external service (in-process mock).
- RabbitMQ tests run only when RabbitMQ is reachable at `RABBITMQ_URL` (default `amqp://guest:guest@localhost:5672/`). Locally they are skipped otherwise, so start one before changing RabbitMQ-related code: `docker run -d --rm -p 127.0.0.1:5672:5672 rabbitmq:4-management`. In CI (`CI` set) an unreachable RabbitMQ is a failure.
- Set `OTEL_EXPORTER_OTLP_ENDPOINT` during `go test` to export traces from tests.

## Conventions

- Package name is `subscriber` (`mqsubscriber` is not a valid Go identifier). CLI logic lives in this package, not `main`, for testability.
- `app.go` stays backend-agnostic. Backend differences go behind `QueueClient`.
- Config is Jsonnet evaluated by `jsonnet-armed` (`must_env()`, `env()`, `secret()`, ...). Do not use `std.extVar()`.
- Import `mqbridge.Message` directly. Do not copy the struct: the wire format must stay identical to mqbridge.
- Take constants and defaults from upstream SDKs when available (e.g. the SimpleMQ default API URL) instead of hardcoding them.
- The environment variable prefix for message headers is `MQ_HEADER_`, not `SIMPLEMQ_HEADER_`.
- Use `t.Context()` instead of `context.Background()` in tests.

## Design decisions

- **Graceful shutdown**: message processing runs with `context.WithoutCancel`, so command execution → response publish → ack completes as a unit even during shutdown. Only waits (semaphore acquire, receive) use the cancellable context.
- **Ack after publish failure**: when response publish retries are exhausted, the request is still acked. Leaving it unacked would re-execute the command on redelivery.
- **Nack never requeues**: SimpleMQ nack is a no-op (the visibility timeout redelivers); RabbitMQ nacks with `requeue=false` so the message goes to the dead-letter exchange if one is configured.
- **RabbitMQ timeouts**: the amqp library ignores context on publish/ack/nack, hence the `withTimeout` goroutine wrapper.
- **RabbitMQ prefetch**: the sum of all handlers' `max_concurrency`, plus one per `reject_on_full` handler and two per `coalesce_on_full` handler. Without the extra slots the broker delivers nothing while every slot holds an unacked message, so nothing can be rejected or held as pending. Prefetch is per channel, not per handler.
- **Message identity**: SimpleMQ message IDs are stable across redeliveries. RabbitMQ delivery tags are per channel and reused after a reconnect, so they must not be used as identity; the circuit breaker uses the `rabbitmq.message_id` header (the publisher must set `MessageId`).
- **coalesce_on_full**: the pending message is taken under the same lock that releases the slot, so a message arriving during a run is never missed. It stays unacked until its own run finishes. A redelivered message that first arrived before the pending one must not supersede it.
- **Response routing**: non-RPC responses drop `rabbitmq.exchange`/`rabbitmq.routing_key`; otherwise the publisher would route them back to the request exchange instead of the response queue.
- **Response chain guard**: every response increments the `mqsubscriber.responded` header, and messages over `max_response_chain` are dropped, to prevent infinite loops when responses are routed back as requests.
- **Trace propagation**: `traceparent` falls back to `rabbitmq.header.traceparent` because mqbridge prefixes custom AMQP headers with `rabbitmq.header.`.
- **Command stderr** is logged at Info, not Warn: stdout is captured as the response body, so commands have to log to stderr.
