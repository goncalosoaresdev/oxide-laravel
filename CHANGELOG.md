# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[Unreleased]: https://github.com/goncalosoaresdev/oxide-laravel/compare/v0.0.1...HEAD
[0.0.1]: https://github.com/goncalosoaresdev/oxide-laravel/releases/tag/v0.0.1
