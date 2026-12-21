# Contributing to Oxide Laravel

Thank you for your interest in contributing to **Oxide Laravel** (`oxidephp/laravel`)! Every contribution — bug reports, documentation improvements, tests, and code changes — is welcome.

## Code of Conduct

By participating in this project, you agree to abide by our [Code of Conduct](CODE_OF_CONDUCT.md).

## Development Setup

You can run tests locally with PHP 8.2+ and Composer, or via Docker without a local PHP toolchain.

### Running Tests & Static Analysis (Local)

```bash
composer install
composer lint
composer analyse
composer test
```

### Running Tests & Static Analysis (Docker)

```bash
docker run --rm -v "$(pwd):/app" -w /app composer:2 install --no-interaction
docker run --rm -v "$(pwd):/app" -w /app php:8.3-cli-alpine sh -c \
  'vendor/bin/phpstan analyse && vendor/bin/phpunit'
```

## Making Changes

1. Fork the repository and create a feature branch from `main` (e.g. `feat/my-feature` or `fix/my-bug`).
2. Keep pull requests focused and small when possible.
3. Add unit or Orchestra Testbench integration tests covering your change under `tests/`.
4. Ensure CI passes on your PR (`Lint, Static Analysis & Tests` across PHP 8.2, 8.3, 8.4 and Laravel 12, 13).

## Architecture Overview

- `src/Queue/`: Native Laravel Queue connector (`oxide_amqp`), queue implementation (`OxideQueue`), job wrapper (`OxideJob`), and AMQP-to-Laravel delivery dispatcher (`DeliveryDispatcher`).
- `src/Amqp/`: Transport abstraction (`AmqpTransport`, `NativeOxideAmqpTransport`, `FakeAmqpTransport`), typed domain event publisher (`OxideAmqp`), `#[Consume]` attribute, and event router.
- `src/Runtime/`: Per-request / per-delivery Laravel state hygiene (`StateResetter`) and trace context propagation (`TraceContext`, `PropagateTraceContext` middleware).
- `src/Facades/`: `Oxide` facade with `Oxide::fake()` testing assertions.
- `bin/oxide-queue-worker.php`: Zero-Octane persistent OxidePHP AMQP worker script executing both Laravel queued jobs and domain events.
- `stubs/oxide.php`: IDE & PHPStan stubs for OxidePHP's embedded C SAPI functions.

## Reporting Security Issues

Please **do not** report security vulnerabilities in public GitHub issues. See [SECURITY.md](SECURITY.md) for responsible disclosure instructions.
