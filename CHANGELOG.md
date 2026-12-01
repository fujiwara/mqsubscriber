# Changelog

## [v0.8.0](https://github.com/fujiwara/mqsubscriber/compare/v0.7.7...v0.8.0) - 2026-12-01

- Rename CLAUDE.md to AGENTS.md by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/73
- Add coalesce_on_full handler option by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/75
- Fix reject_on_full never rejecting on RabbitMQ by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/76
- Update dependencies by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/77

## [v0.7.7](https://github.com/fujiwara/mqsubscriber/compare/v0.7.6...v0.7.7) - 2026-05-06
- Add reject_on_full handler option by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/65

## [v0.7.6](https://github.com/fujiwara/mqsubscriber/compare/v0.7.5...v0.7.6) - 2026-04-27
- Retry publish subcommand with exponential backoff by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/55

## [v0.7.6](https://github.com/fujiwara/mqsubscriber/compare/v0.7.5...v0.7.6) - 2026-04-25
- Retry publish subcommand with exponential backoff by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/55

## [v0.7.5](https://github.com/fujiwara/mqsubscriber/compare/v0.7.4...v0.7.5) - 2026-04-16
- Generate message_id for publish subcommand by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/53

## [v0.7.4](https://github.com/fujiwara/mqsubscriber/compare/v0.7.3...v0.7.4) - 2026-04-15
- Add OpenTelemetry metrics for log messages by level by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/50
- Add message_id to all logs and trace spans via context by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/52

## [v0.7.3](https://github.com/fujiwara/mqsubscriber/compare/v0.7.2...v0.7.3) - 2026-04-14
- Add circuit breaker for handler error threshold by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/48

## [v0.7.2](https://github.com/fujiwara/mqsubscriber/compare/v0.7.1...v0.7.2) - 2026-04-10
- Send SIGTERM instead of SIGKILL on command timeout by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/46

## [v0.7.1](https://github.com/fujiwara/mqsubscriber/compare/v0.7.0...v0.7.1) - 2026-04-10
- Fix command failure observability gaps by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/44

## [v0.7.0](https://github.com/fujiwara/mqsubscriber/compare/v0.6.5...v0.7.0) - 2026-04-09
- Initialize metric counters to zero at startup by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/42

## [v0.6.5](https://github.com/fujiwara/mqsubscriber/compare/v0.6.4...v0.6.5) - 2026-04-09
- Fix OTel shutdown error on signal by using WithoutCancel by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/40

## [v0.6.4](https://github.com/fujiwara/mqsubscriber/compare/v0.6.3...v0.6.4) - 2026-04-09
- Propagate W3C trace context via TRACEPARENT env var by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/37

## [v0.6.4](https://github.com/fujiwara/mqsubscriber/compare/v0.6.3...v0.6.4) - 2026-04-09
- Propagate W3C trace context via TRACEPARENT env var by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/37

## [v0.6.3](https://github.com/fujiwara/mqsubscriber/compare/v0.6.2...v0.6.3) - 2026-04-09
- Add publish span and lower OTel setup log to Debug by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/35

## [v0.6.2](https://github.com/fujiwara/mqsubscriber/compare/v0.6.1...v0.6.2) - 2026-04-07
- Do not mark execute span as error for response_ignore exit codes by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/32
- Include non-prefixed headers as AMQP headers in RabbitMQ publisher by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/31

## [v0.6.2](https://github.com/fujiwara/mqsubscriber/compare/v0.6.1...v0.6.2) - 2026-04-07
- Do not mark execute span as error for response_ignore exit codes by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/32
- Include non-prefixed headers as AMQP headers in RabbitMQ publisher by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/31

## [v0.6.1](https://github.com/fujiwara/mqsubscriber/compare/v0.6.0...v0.6.1) - 2026-04-03
- RabbitMQ: nack without requeue to prevent redelivery loops by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/28

## [v0.6.1](https://github.com/fujiwara/mqsubscriber/compare/v0.6.0...v0.6.1) - 2026-04-03
- RabbitMQ: nack without requeue to prevent redelivery loops by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/28

## [v0.6.0](https://github.com/fujiwara/mqsubscriber/compare/v0.5.1...v0.6.0) - 2026-04-03
- Add --request/--response flag to publish command by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/25
- Add drop_unmatched config for unmatched messages by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/27

## [v0.5.1](https://github.com/fujiwara/mqsubscriber/compare/v0.5.0...v0.5.1) - 2026-04-02
- Suppress context cancellation error log in drainQueue by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/23

## [v0.5.0](https://github.com/fujiwara/mqsubscriber/compare/v0.4.1...v0.5.0) - 2026-04-02
- Add elapsed time to command execution logs by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/15
- Add publish subcommand by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/17
- Add response chain guard to prevent infinite loops by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/18
- Bump github.com/alecthomas/kong from 1.14.0 to 1.15.0 by @dependabot[bot] in https://github.com/fujiwara/mqsubscriber/pull/21
- Bump actions/setup-go from 6.3.0 to 6.4.0 by @dependabot[bot] in https://github.com/fujiwara/mqsubscriber/pull/20

## [v0.4.1](https://github.com/fujiwara/mqsubscriber/compare/v0.4.0...v0.4.1) - 2026-03-26
- Add log_header_fields option for handler logging by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/13

## [v0.4.0](https://github.com/fujiwara/mqsubscriber/compare/v0.3.1...v0.4.0) - 2026-03-26
- Add match_pattern option for AMQP topic-style wildcard matching by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/11

## [v0.3.1](https://github.com/fujiwara/mqsubscriber/compare/v0.3.0...v0.3.1) - 2026-03-25
- Rename request.routing_keys to request.routing_key by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/9

## [v0.3.0](https://github.com/fujiwara/mqsubscriber/compare/v0.2.3...v0.3.0) - 2026-03-25
- Document response.reply_to mode and fix README inconsistencies by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/6
- Inherit parent process env and add per-handler env config by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/8

## [v0.2.3](https://github.com/fujiwara/mqsubscriber/compare/v0.2.2...v0.2.3) - 2026-03-25

## [v0.2.2](https://github.com/fujiwara/mqsubscriber/commits/v0.2.2) - 2026-03-25
- Add RabbitMQ support and rename to mqsubscriber by @fujiwara in https://github.com/fujiwara/mqsubscriber/pull/2
- Bump github.com/fujiwara/mqbridge from 0.1.0 to 0.3.1 by @dependabot[bot] in https://github.com/fujiwara/mqsubscriber/pull/4
- Bump github.com/fujiwara/simplemq-cli from 0.7.1 to 0.8.0 by @dependabot[bot] in https://github.com/fujiwara/mqsubscriber/pull/3

## [v0.2.2](https://github.com/fujiwara/simplemq-subscriber/compare/v0.2.1...v0.2.2) - 2026-03-24
- Drain queue continuously instead of one poll per tick by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/20

## [v0.2.1](https://github.com/fujiwara/simplemq-subscriber/compare/v0.2.0...v0.2.1) - 2026-03-24
- Log command stderr line by line by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/18

## [v0.2.0](https://github.com/fujiwara/simplemq-subscriber/compare/v0.1.1...v0.2.0) - 2026-03-23
- Fix graceful shutdown returning context canceled error by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/15
- Add log_message and log_body_fields to handler config by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/17

## [v0.1.1](https://github.com/fujiwara/simplemq-subscriber/compare/v0.1.0...v0.1.1) - 2026-03-23
- Improve logging visibility for message processing by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/12

## [v0.1.1](https://github.com/fujiwara/simplemq-subscriber/compare/v0.1.0...v0.1.1) - 2026-03-23
- Improve logging visibility for message processing by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/12

## [v0.1.0](https://github.com/fujiwara/simplemq-subscriber/compare/v0.0.3...v0.1.0) - 2026-03-22
- Update README: architecture diagrams, section order, and observability details by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/6
- Add end-to-end RPC example with Docker Compose by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/8
- Make response queue optional and default response to false by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/9
- Add response_ignore option to suppress response by exit code by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/11

## [v0.1.0](https://github.com/fujiwara/simplemq-subscriber/compare/v0.0.3...v0.1.0) - 2026-03-13
- Update README: architecture diagrams, section order, and observability details by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/6
- Add end-to-end RPC example with Docker Compose by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/8
- Make response queue optional and default response to false by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/9

## [v0.0.3](https://github.com/fujiwara/simplemq-subscriber/compare/v0.0.2...v0.0.3) - 2026-03-12
- Add RPC response routing and response status headers by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/5

## [v0.0.2](https://github.com/fujiwara/simplemq-subscriber/compare/v0.0.1...v0.0.2) - 2026-03-12
- Use sscli.SecretNativeFunction instead of duplicated code by @fujiwara in https://github.com/fujiwara/simplemq-subscriber/pull/2

## [v0.0.1](https://github.com/fujiwara/simplemq-subscriber/commits/v0.0.1) - 2026-03-12
