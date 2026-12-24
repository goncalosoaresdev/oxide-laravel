<?php

declare(strict_types=1);

/**
 * IDE & PHPStan stubs for OxidePHP's embedded Rust/C SAPI runtime functions.
 *
 * Do not require this file at runtime; it is only intended for static analysis
 * (`phpstan.neon`) and editor autocompletion.
 */

/**
 * Block until the next HTTP request arrives on this ZTS worker thread.
 *
 * @param  callable(array<string, mixed>): (?array<string, mixed>)  $handler
 */
function oxide_handle_request(callable $handler): bool
{
    return false;
}

/**
 * Block until the next HTTP request arrives, hydrated directly into `Illuminate\Http\Request`.
 *
 * @param  callable(\Illuminate\Http\Request): (?array<string, mixed>)  $handler
 */
function oxide_handle_laravel_request(callable $handler): bool
{
    return false;
}

/**
 * Begin a streaming HTTP response through Hyper without buffering in PHP memory.
 *
 * @param  array<string, string|list<string>>  $headers
 */
function oxide_stream_start(int $status, array $headers = []): bool
{
    return false;
}

/**
 * Write a chunk to the active streaming HTTP response.
 */
function oxide_stream_chunk(string $chunk): bool
{
    return false;
}

/**
 * Poll the next HTTP request or completed async Tokio I/O event (Fiber worker mode).
 *
 * @return array<string, mixed>|null
 */
function oxide_poll_event(int $activeFibers, int $maxFibers): ?array
{
    return null;
}

/**
 * Poll the next Laravel HTTP request or completed async Tokio I/O event (Fiber worker mode).
 *
 * @return array<string, mixed>|null
 */
function oxide_poll_laravel_event(int $activeFibers, int $maxFibers): ?array
{
    return null;
}

/**
 * Complete an async Fiber HTTP request by request ID.
 *
 * @param  array<string, string|list<string>>  $headers
 */
function oxide_finish_request(int $requestId, int $status, array $headers = [], string $body = ''): bool
{
    return false;
}

/**
 * Submit an async Tokio sleep operation and return its operation ID for `Fiber::suspend()`.
 */
function oxide_submit_sleep(int $milliseconds): int
{
    return 0;
}

/**
 * Submit an async outbound HTTP request through Tokio's shared reqwest HTTP/2 pool.
 *
 * @param  array<string, string>  $headers
 */
function oxide_submit_http(string $method, string $url, array $headers = [], string $body = ''): int
{
    return 0;
}

/**
 * Block until the next RabbitMQ/AMQP delivery arrives on this ZTS worker thread.
 *
 * @param  callable(array<string, mixed>): (string|bool|array<string, mixed>|null)  $handler
 */
function oxide_handle_amqp_delivery(callable $handler): bool
{
    return false;
}

/**
 * Publish an AMQP message through OxidePHP's pooled Rust publisher with optional broker confirms.
 *
 * @param  array<string, mixed>  $options
 */
function oxide_amqp_publish(string $exchange, string $routingKey, string $body, array $options = []): bool
{
    return false;
}

/**
 * Publish an AMQP message that is routed to `$exchange` / `$routingKey` after `$delayMs` milliseconds.
 *
 * @param  array<string, mixed>  $options
 */
function oxide_amqp_publish_delayed(string $exchange, string $routingKey, string $body, int $delayMs, array $options = []): bool
{
    return false;
}

/**
 * Return the last error message recorded by `oxide_amqp_publish()` on this worker thread.
 */
function oxide_amqp_last_error(): string
{
    return '';
}

/**
 * Add `$value` to a counter on `/metrics`. Returns false, with a warning, when it is refused.
 *
 * @param  array<string, scalar|null>  $labels
 */
function oxide_metric_inc(string $name, array $labels = [], float $value = 1.0): bool
{
    return false;
}

/**
 * Set a gauge on `/metrics`. Returns false, with a warning, when it is refused.
 *
 * @param  array<string, scalar|null>  $labels
 */
function oxide_metric_set(string $name, float $value, array $labels = []): bool
{
    return false;
}
