# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.3] - 2026-12-25

### Security
- A guard injected as `Illuminate\Contracts\Auth\Guard` kept the user of an earlier message. Once a job or handler had logged a user in, code that gets the guard this way saw that user for all later messages of the worker. `Auth::` and `auth()` were not affected.

### Fixed
- Queued jobs now run through Laravel's own queue worker, so they fail and retry as with `queue:work`:
  - Exceptions of failed jobs are reported to the exception handler. Before, they did not show up in logs or error trackers.
  - A job that calls `$this->fail()` is recorded in `failed_jobs`.
  - A job with `retryUntil()` is retried until then. Before, `$tries` still applied, and without it the job failed on the first exception.
  - A job that releases itself and then throws is no longer queued twice.
  - `$maxExceptions` is respected.
- Every login in a job or handler left its guard and user in memory.
- Values remembered with `once()` and `Log::shareContext()` leaked into later messages.
- `DB::whenQueryingForLongerThan()` added up the queries of all messages, and called its handler only once per worker.
- The trace headers of an HTTP request could reach jobs and events of a later request whose route does not use `PropagateTraceContext`.

## [0.0.2] - 2026-12-24

### Added
- Event classes: `#[Event('order.created', version: 1)]`, `Oxide::publish(new OrderCreated(...))`, and handlers that take the class as a parameter. An event that does not fit its class or version is dead-lettered without retries.
- `oxide:events:export` and `oxide:events:check` keep a contract file of the events a service publishes and consumes, and fail on changes that break consumers.
- `oxide:events` shows events and handlers, also as a Mermaid diagram across services.
- `oxide:topology` creates the queues, dead-letter queues and bindings the handlers need.
- `oxide_events_processed_total` on the runtime's `/metrics` counts events by outcome. Needs a runtime with `oxide_metric_inc()`.
- `oxide:outbox:work --listen=0.0.0.0:9090` serves metrics about the outbox.
- Transactional outbox (`OXIDE_OUTBOX=true`): events published inside a database transaction are saved with it and sent after the commit. `oxide:outbox:work` sends the ones that could not be sent right away, and `oxide:outbox:status` shows what is waiting.
- `#[Consume(idempotent: true)]` runs a handler in a transaction and skips events it already processed. `oxide:inbox:prune` deletes old records.
- Retries with backoff for domain events: `#[Consume(tries: 5, backoff: [5, 30, 120])]`, or `OXIDE_EVENTS_TRIES` and `OXIDE_EVENTS_BACKOFF` for all handlers. A retry only goes to the queue that failed.
- `oxide:dlq:list`, `oxide:dlq:retry` and `oxide:dlq:purge` commands for dead-letter queues, using the RabbitMQ management API.
- `OXIDE_EVENTS_UNHANDLED` logs or dead-letters events that have no handler. They are still dropped silently by default.
- `OXIDE_EVENTS_MANDATORY` makes `Oxide::publish()` throw when an event reaches no queue.
- Published events get a `message_id` unless you set one.

### Fixed
- Facades of an application's own scoped bindings kept the object of an earlier message, so its data could leak into later ones.
- Delayed jobs and retries with backoff were lost with the default `ttl_dlx` strategy unless a `{queue}.delayed` queue had been created by hand. The runtime now declares the delay queues. Needs a runtime with `oxide_amqp_publish_delayed()`; older ones throw an `AmqpPublishException`.
- Short delays no longer wait behind longer ones in the same delay queue.
- When a retry cannot be published, the original job is requeued instead of being dropped.
- With a custom `delay_exchange` and `ttl_dlx`, a missing delay queue now throws instead of losing the job.

### Changed
- `Oxide::fake()` records delayed jobs under their target queue with a `delay_ms` option, not under `{queue}.delayed`.

## [0.0.1] - 2026-12-22

### Added
- Native Laravel Queue driver (`oxide_amqp`) backed by OxidePHP's Rust `oxide_amqp_publish()` pooled publisher with broker confirms and configurable delayed-job strategies (`ttl_dlx`, `delayed_exchange`, `immediate`).
- Full `OxideJob` implementation supporting Laravel `ShouldQueue` jobs, retries with backoff, `failed_jobs` logging, `JobProcessing`/`JobProcessed`/`JobFailed` events, and broker disposition mapping (`ack`/`nack`/`requeue`/`reject`).
- Unified `DeliveryDispatcher` and drop-in `bin/oxide-queue-worker.php` capable of executing standard Laravel queued jobs and typed domain events on the same OxidePHP AMQP worker pool.
- `Oxide` facade and `Oxide::fake()` testing utilities with `assertPublished`, `assertPublishedTimes`, and `assertNothingPublished`.
- `#[Consume]` attribute and `EventRegistry` for declarative domain event handler registration.
- Automatic W3C `traceparent` and `X-Request-Id` propagation across HTTP ingress (`PropagateTraceContext` middleware), Laravel `Context`/logs, outbound AMQP publishes, and incoming AMQP deliveries.
- `StateResetter` utility flushing scoped container instances, Laravel `Context`, `Log::withoutContext()`, auth guards, session drivers, queued cookies, view state, route controllers, uncommitted DB transactions, locale, and custom flush hooks.
- Complete PHPStan/IDE stubs (`stubs/oxide.php`) for all OxidePHP embedded C SAPI functions.

[Unreleased]: https://github.com/goncalosoaresdev/oxide-laravel/compare/v0.0.3...HEAD
[0.0.3]: https://github.com/goncalosoaresdev/oxide-laravel/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/goncalosoaresdev/oxide-laravel/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/goncalosoaresdev/oxide-laravel/releases/tag/v0.0.1
