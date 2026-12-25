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
  - Consume jobs on OxidePHP's `OXIDE_MODE=amqp` persistent ZTS workers (`bin/oxide-queue-worker.php`) with Rust-managed background heartbeats (no more missed-heartbeat duplicate jobs), Laravel's own handling of retries, failures and job events, graceful `SIGTERM` drain, and Prometheus `/metrics`.
  - Configurable delayed-job delivery: stock RabbitMQ TTL + Dead-Letter Exchange (`ttl_dlx`, default, delay queues are declared for you), RabbitMQ delayed-message exchange (`delayed_exchange`), or `immediate`.
- **Unified Domain Event Bus & `#[Consume]` Routing**
  - Publish typed JSON/raw events via `Oxide::publish('order.created', [...])` with service `app_id`, persistent delivery, and broker confirms.
  - Route incoming cross-service events declaratively via `config/oxide.php` wildcards (`order.*`) or PHP 8.2+ `#[Consume(routingKey: 'order.created')]` attributes — right alongside standard Laravel jobs on the same worker pool.
- **Automatic Distributed Trace Propagation**
  - Captures `X-Request-Id`, W3C `traceparent`, and `tracestate` from HTTP ingress (`PropagateTraceContext` middleware) into Laravel `Context` and `Log::withContext()`.
  - Automatically injects trace headers into outbound `dispatch()` and `Oxide::publish()` calls and restores them when AMQP workers execute the job/event.
- **Persistent Worker State Hygiene (`StateResetter`)**
  - Flushes scoped container instances, Laravel `Context`, log context, `once()` values, auth guards, active session drivers, queued cookies, view state, route controllers, uncommitted DB transactions, locale, and custom flush hooks after every request or delivery.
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

### 4. Retry Failed Events

By default, a handler that throws gets one try. Give it more with a wait before each retry, in seconds (the last value repeats):

```php
#[Consume(routingKey: 'order.created', tries: 5, backoff: [5, 30, 120])]
public function onCreated(Delivery $delivery, array $payload): void
```

`OXIDE_EVENTS_TRIES` and `OXIDE_EVENTS_BACKOFF` set the default for all handlers.

- A retry goes only to the queue that failed, so other services do not receive the event again. The handler sees the original exchange and routing key, and `$delivery->attempts()`.
- After the last try the event goes to the queue's dead-letter exchange. **RabbitMQ deletes it if the queue has none.**
- Return `Disposition::Nack` to skip the remaining tries.
- Handlers can see an event more than once and out of order. Every published event has a `message_id`, which stays the same across retries.
- Only exceptions are retried. A handler stopped by `OXIDE_REQUEST_TIMEOUT` follows `OXIDE_AMQP_ON_TIMEOUT`, so set timeouts on HTTP and database calls below it.

Events that nothing handles are dropped silently. Set `OXIDE_EVENTS_UNHANDLED=log` to get a warning, or `reject` to also dead-letter them. Set `OXIDE_EVENTS_MANDATORY=true` to make `Oxide::publish()` throw when an event reaches no queue.

### 5. Inspect and Retry Dead Letters

```bash
php artisan oxide:dlq:list events.dlq --payload
php artisan oxide:dlq:retry events.dlq --limit=50
php artisan oxide:dlq:purge events.dlq
```

`oxide:dlq:retry` sends each message back to the queue it failed in, with its tries reset. If it is interrupted, messages can be duplicated but are not lost.

The commands use the RabbitMQ management API, by default on port 15672 of the `OXIDE_AMQP_URL` host. Set `OXIDE_RABBITMQ_API_URL`, `OXIDE_RABBITMQ_API_USER` and `OXIDE_RABBITMQ_API_PASSWORD` if yours is elsewhere. The user needs the `management` tag.

### 6. Never Lose or Repeat an Event

Create the tables and turn on the outbox:

```bash
php artisan vendor:publish --tag=oxide-migrations
php artisan migrate
# then set OXIDE_OUTBOX=true
```

**Outbox.** An event published inside a database transaction is saved with it and sent after the commit. If the transaction rolls back, the event is never sent. If RabbitMQ is down, the request still succeeds and the event waits:

```php
DB::transaction(function () use ($data) {
    $order = Order::create($data);
    Oxide::publish('order.created', ['order_id' => $order->id]);
});
```

Keep the sender running in its own container (same image, `php` as the entrypoint). It publishes events that could not be sent right after the commit. You can run several:

```bash
php artisan oxide:outbox:work
php artisan oxide:outbox:status --max-age=300   # exits with 1 when events are stuck, for alerts
```

- Events published outside a transaction are sent at once, as without the outbox.
- Queued jobs do not use the outbox.
- An event can be sent twice, for example when a process dies right after sending, and events can arrive out of order.

**Idempotent handlers.** This handler runs in a transaction that also records the event, so a duplicate changes your database once:

```php
#[Consume(routingKey: 'order.created', tries: 5, backoff: [5, 30, 120], idempotent: true)]
```

It covers changes on the outbox's database connection only. An email or a call to another API can still happen twice, so pass those a key such as `$delivery->messageId`. Schedule `oxide:inbox:prune` daily to forget events older than 14 days.

### 7. Define Events as Classes

An event class gives publisher and consumer the same names and types:

```php
use OxidePhp\Laravel\Events\Attributes\Event;

#[Event('order.created')]
final readonly class OrderCreated
{
    public function __construct(
        public int $orderId,
        public Money $total,              // a class with public promoted properties
        public CarbonImmutable $createdAt,
        public ?string $note = null,
    ) {}
}

Oxide::publish(new OrderCreated(42, $total, now()->toImmutable()));
```

The consuming service has its own class with the properties it needs. It takes the event name from the class:

```php
#[Consume(tries: 5, backoff: [5, 30, 120])]
public function onCreated(OrderCreated $event, Delivery $delivery): void
```

- Every constructor parameter must be a public promoted property. Scalars, arrays, dates, backed enums and nested classes work.
- Properties the class does not know are ignored. A missing or wrong one dead-letters the event without retries.
- Events published as arrays also reach typed handlers, as version 1. Handlers that take `(Delivery $delivery, array $payload)` keep working.

**Versions.** For a change that breaks consumers, add a class with `#[Event('order.created', version: 2)]`. First deploy consumers with a handler for each version, then publish the new one. An event in a version that no handler takes is dead-lettered, not dropped.

### 8. Catch Breaking Changes in CI

List the classes this service publishes in `config/oxide.php` under `amqp.events`, then write and commit the contract file:

```bash
php artisan oxide:events:export                      # writes oxide-events.json
php artisan oxide:events:check                       # in CI: fails on a breaking change or an outdated file
php artisan oxide:events:check --with=../contracts   # also checks against the files of your other services
```

Removing a property, changing its type, making it nullable or adding an enum value breaks consumers. Adding a property does not. `--with` takes files or directories, so collect the contract files where every pipeline can read them, such as a shared repository.

`oxide:events` lists the events and their handlers. `oxide:events --with=../contracts --mermaid` draws which service sends what to whom.

### 9. Create Queues and Bindings

```bash
php artisan oxide:topology           # shows what is missing in RabbitMQ
php artisan oxide:topology --apply   # creates it
```

It creates a durable queue for your handlers (quorum by default), its `{queue}.dlq` dead-letter queue, the topic exchange and one binding per handler. It never changes or deletes anything: it warns about bindings without a handler, and prints a policy for queues that have no dead-letter exchange.

It uses the management API, like the `oxide:dlq:*` commands, and the user needs the `configure`, `write` and `read` permissions. Leave `OXIDE_AMQP_DECLARE_QUEUE` off for these queues.

### 10. Monitor Events

With an OxidePHP image newer than v0.0.9, consumers add this counter to the runtime's `/metrics`:

```
oxide_events_processed_total{event="order.created",queue="billing",outcome="ack"} 12
```

`event` is the handler's pattern, or `other` when no handler wants the event.

| Outcome | Meaning |
| --- | --- |
| `ack` | Handled |
| `duplicate` | Skipped by an idempotent handler |
| `retry` | Failed and will be tried again |
| `failed` | Failed on its last try and was dead-lettered |
| `invalid` | Did not fit the event class or its version, and was dead-lettered |
| `unhandled` | Had no handler |
| `error` | Failed with retries off, so `OXIDE_AMQP_ON_ERROR` applied |
| `nack`, `reject`, `requeue`, `reject_requeue`, `other` | Returned by the handler |

The outbox sender serves its own metrics with `php artisan oxide:outbox:work --listen=0.0.0.0:9090`: `oxide_outbox_waiting`, `oxide_outbox_oldest_seconds`, `oxide_outbox_sent_total` and `oxide_outbox_failed_total`. The totals cover that process only.

### 11. Publish from Artisan and the Scheduler

`Oxide::publish()` and the `oxide_amqp` queue also work in `php artisan` commands, the scheduler and `tinker`, in OxidePHP images newer than v0.0.9.

### 12. Testing Without Docker or RabbitMQ

```php
use OxidePhp\Laravel\Facades\Oxide;

$fake = Oxide::fake();

Oxide::publish('order.created', ['order_id' => 42]);

$fake->assertPublished('order.created', fn (array $msg) => $msg['decoded']['order_id'] === 42);
$fake->assertPublishedTimes('order.created', 1);
$fake->assertPublished(OrderCreated::class); // events published as objects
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
