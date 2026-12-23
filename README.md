# Oxide Laravel

[![CI](https://github.com/goncalosoaresdev/oxide-laravel/actions/workflows/ci.yml/badge.svg)](https://github.com/goncalosoaresdev/oxide-laravel/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![PHP Versions](https://img.shields.io/badge/PHP-8.2%20--%208.4-777BB4.svg)](#supported-versions)
[![Built for OxidePHP](https://img.shields.io/badge/Built%20for-OxidePHP-orange.svg)](https://github.com/goncalosoaresdev/oxidephp)

First-party Laravel integration package (`oxidephp/laravel`) for **[OxidePHP](https://github.com/goncalosoaresdev/oxidephp)** microservices.

Turns OxidePHP's embedded Rust + ZTS `libphp` runtime and native `oxide-amqp` engine into a drop-in Laravel service platform — complete with a native RabbitMQ/AMQP Queue driver, typed domain event bus, automatic distributed trace propagation, persistent-worker state hygiene, and `Oxide::fake()` test utilities.

---

## Key Features

- **Native Laravel Queue Driver (`oxide_amqp`)**
  - Dispatch standard Laravel `ShouldQueue` jobs (`dispatch()`, `Bus::chain()`, `Bus::batch()`, `Mail::queue()`, queued notifications, `ShouldQueueAfterCommit`) directly through OxidePHP's pooled Rust `oxide_amqp_publish()` bridge with broker publisher confirms — zero per-request TCP/AMQP connection storms.
  - Consume jobs on OxidePHP's `OXIDE_MODE=amqp` persistent ZTS workers (`bin/oxide-queue-worker.php`) with Rust-managed background heartbeats (no more missed-heartbeat duplicate jobs), automatic retries with backoff, `failed_jobs` logging, graceful `SIGTERM` drain, and Prometheus `/metrics`.
  - Configurable delayed-job delivery: stock RabbitMQ TTL + Dead-Letter Exchange (`ttl_dlx`, default, delay queues are declared for you), RabbitMQ delayed-message exchange (`delayed_exchange`), or `immediate`.
- **Unified Domain Event Bus & `#[Consume]` Routing**
  - Publish typed JSON/raw events via `Oxide::publish('order.created', [...])` with service `app_id`, persistent delivery, and broker confirms.
  - Route incoming cross-service events declaratively via `config/oxide.php` wildcards (`order.*`) or PHP 8.2+ `#[Consume(routingKey: 'order.created')]` attributes — right alongside standard Laravel jobs on the same worker pool.
- **Automatic Distributed Trace Propagation**
  - Captures `X-Request-Id`, W3C `traceparent`, and `tracestate` from HTTP ingress (`PropagateTraceContext` middleware) into Laravel `Context` and `Log::withContext()`.
  - Automatically injects trace headers into outbound `dispatch()` and `Oxide::publish()` calls and restores them when AMQP workers execute the job/event.
- **Persistent Worker State Hygiene (`StateResetter`)**
  - Flushes scoped container instances, Laravel `Context`, `Log::withoutContext()`, auth guards, active session drivers, queued cookies, view state, route controllers, uncommitted DB transactions, locale, and custom flush hooks after every request or delivery.
- **First-Class Testing & Static Analysis**
  - `Oxide::fake()` swaps both `Oxide::publish()` and the `oxide_amqp` Laravel queue driver to an in-memory fake with `assertPublished`, `assertPublishedTimes`, and `assertNothingPublished`.
  - Ships complete PHPStan / IDE stubs (`stubs/oxide.php`) for all `oxide_*` embedded C SAPI functions.

---

## Supported Versions

| Stack | Supported Versions |
|---|---|
| **PHP** | `8.2`, `8.3`, `8.4` |
| **Laravel** | `12.x`, `13.x` |
| **OxidePHP Runtime** | `v0.0.6+` |

---

## Installation

```bash
composer require oxidephp/laravel
```

Publish the configuration file:

```bash
php artisan vendor:publish --tag=oxide-config
```

---

## Quick Start

### 1. Configure the Native `oxide_amqp` Queue Connection

Add the `oxide_amqp` connection to `config/queue.php`:

```php
'connections' => [
    // ...
    'oxide_amqp' => [
        'driver' => 'oxide_amqp',
        'queue' => env('OXIDE_AMQP_QUEUE', 'default'),
        'exchange' => env('OXIDE_AMQP_QUEUE_EXCHANGE', ''),
        'delay_strategy' => env('OXIDE_AMQP_DELAY_STRATEGY', 'ttl_dlx'),
        'delay_queue_suffix' => '.delayed',
        'confirm' => true,
        'delivery_mode' => 2,
        'failed_disposition' => 'ack', // 'ack' (recorded in failed_jobs) | 'nack' (route to DLX)
        'after_commit' => false,
    ],
],
```

Set `QUEUE_CONNECTION=oxide_amqp` and run your existing Laravel jobs unchanged:

```php
ProcessInvoice::dispatch($invoiceId)->onQueue('billing')->delay(now()->addSeconds(30));
```

### 2. Run the OxidePHP Queue & AMQP Consumer Pod

Point OxidePHP's `OXIDE_MODE=amqp` container at the bundled worker script:

```bash
docker run --rm \
  -v /path/to/your-laravel-app:/var/www/app \
  -e OXIDE_MODE=amqp \
  -e OXIDE_SCRIPT=/var/www/app/vendor/oxidephp/laravel/bin/oxide-queue-worker.php \
  -e LARAVEL_APP_DIR=/var/www/app \
  -e OXIDE_AMQP_URL="amqp://user:pass@rabbitmq:5672/%2f" \
  -e OXIDE_AMQP_QUEUE="default,billing" \
  -e OXIDE_ADMIN_LISTEN="0.0.0.0:9090" \
  ghcr.io/goncalosoaresdev/oxidephp:php8.3
```

### 3. Publish & Consume Cross-Service Domain Events

```php
use OxidePhp\Laravel\Facades\Oxide;

Oxide::publish('order.created', [
    'order_id' => $order->id,
    'total_cents' => $order->total_cents,
], exchange: 'domain.events', options: [
    'type' => 'OrderCreated',
]);
```

Consume events with `#[Consume]` (register the class in `config/oxide.php` under `amqp.consumers`):

```php
use OxidePhp\Laravel\Amqp\Attributes\Consume;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;

final class OrderConsumer
{
    #[Consume(routingKey: 'order.created')]
    public function onCreated(Delivery $delivery, array $payload): Disposition
    {
        // Process cross-service event...
        return Disposition::Ack;
    }
}
```

### 4. Testing Without Docker or RabbitMQ

```php
use OxidePhp\Laravel\Facades\Oxide;

$fake = Oxide::fake();

Oxide::publish('order.created', ['order_id' => 42]);

$fake->assertPublished('order.created', fn (array $msg) => $msg['decoded']['order_id'] === 42);
$fake->assertPublishedTimes('order.created', 1);
```

---

## Running Tests Locally

```bash
# Via Docker (no local PHP or Composer required)
docker run --rm -v "$(pwd):/app" -w /app composer:2 install --no-interaction
docker run --rm -v "$(pwd):/app" -w /app php:8.3-cli-alpine sh -c \
  'composer lint && vendor/bin/phpstan analyse && vendor/bin/phpunit'
```

---

## Contributing & Community

Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md) before opening a pull request.

- **Security issues**: Please report vulnerabilities privately per [SECURITY.md](SECURITY.md).
- **Changelog**: See [CHANGELOG.md](CHANGELOG.md).

## License

Licensed under the [MIT License](LICENSE).
