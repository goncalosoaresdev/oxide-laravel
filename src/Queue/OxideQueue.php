<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Queue;

use DateInterval;
use DateTimeInterface;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Queue;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Runtime\TraceContext;

/**
 * Native Laravel Queue driver backed by OxidePHP's Rust `oxide_amqp_publish()` pool.
 *
 * Outbound `dispatch()` calls reuse Rust's pre-warmed AMQP publisher channels with
 * broker confirms. Inbound jobs are pushed by OxidePHP's Rust AMQP consumer runtime
 * (`OXIDE_MODE=amqp`) into `DeliveryDispatcher` via `bin/oxide-queue-worker.php`.
 */
class OxideQueue extends Queue implements QueueContract
{
    public function __construct(
        private AmqpTransport $transport,
        private readonly TraceContext $traceContext,
        private readonly string $defaultQueue = 'default',
        private readonly string $exchange = '',
        private readonly string $delayStrategy = 'ttl_dlx',
        private readonly string $delayExchange = '',
        private readonly string $delayQueueSuffix = '.delayed',
        private readonly bool $confirm = true,
        private readonly bool $mandatory = false,
        private readonly int $deliveryMode = 2,
        private readonly string $serviceName = '',
        private readonly string $failedDisposition = 'ack',
        bool $dispatchAfterCommit = false,
    ) {
        $this->dispatchAfterCommit = $dispatchAfterCommit;
    }

    /**
     * AMQP push consumers do not poll queue depths in-band.
     *
     * @param  string|null  $queue
     */
    public function size($queue = null): int
    {
        return 0;
    }

    /**
     * @param  string|null  $queue
     */
    public function pendingSize($queue = null): int
    {
        return 0;
    }

    /**
     * @param  string|null  $queue
     */
    public function delayedSize($queue = null): int
    {
        return 0;
    }

    /**
     * @param  string|null  $queue
     */
    public function reservedSize($queue = null): int
    {
        return 0;
    }

    /**
     * @param  string|null  $queue
     */
    public function creationTimeOfOldestPendingJob($queue = null): ?int
    {
        return null;
    }

    /**
     * Push a new job onto the queue.
     *
     * @param  string|object  $job
     * @param  mixed  $data
     * @param  string|null  $queue
     */
    public function push($job, $data = '', $queue = null): mixed
    {
        return $this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            null,
            fn (string $payload, ?string $queue) => $this->pushRaw($payload, $queue)
        );
    }

    /**
     * Push a raw payload onto the queue.
     *
     * @param  string  $payload
     * @param  string|null  $queue
     * @param  array<string, mixed>  $options
     */
    public function pushRaw($payload, $queue = null, array $options = []): mixed
    {
        $targetQueue = $this->getQueue($queue);
        $jobId = $this->extractPayloadId($payload);
        $attempts = max(1, (int) ($options['attempts'] ?? 1));

        $publishOptions = $this->buildPublishOptions(
            jobId: $jobId,
            attempts: $attempts,
            extraHeaders: is_array($options['headers'] ?? null) ? $options['headers'] : [],
            extraOptions: $options,
        );

        $exchange = is_string($options['exchange'] ?? null) ? $options['exchange'] : $this->exchange;

        $this->transport->publish($exchange, $targetQueue, $payload, $publishOptions);

        return $jobId;
    }

    /**
     * Push a new job onto the queue after (n) seconds.
     *
     * @param  DateTimeInterface|DateInterval|int  $delay
     * @param  string|object  $job
     * @param  mixed  $data
     * @param  string|null  $queue
     */
    public function later($delay, $job, $data = '', $queue = null): mixed
    {
        return $this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            $delay,
            fn (string $payload, ?string $queue, mixed $delay) => $this->laterRaw($delay, $payload, $queue)
        );
    }

    /**
     * Push a raw payload with a delay onto the queue.
     *
     * @param  DateTimeInterface|DateInterval|int  $delay
     * @param  array<string, mixed>  $options
     */
    public function laterRaw(DateTimeInterface|DateInterval|int $delay, string $payload, ?string $queue = null, array $options = []): mixed
    {
        $delaySeconds = max(0, $this->secondsUntil($delay));
        if ($delaySeconds <= 0 || $this->delayStrategy === 'immediate') {
            return $this->pushRaw($payload, $queue, $options);
        }

        $targetQueue = $this->getQueue($queue);
        $jobId = $this->extractPayloadId($payload);
        $attempts = max(1, (int) ($options['attempts'] ?? 1));
        $delayMs = (string) ($delaySeconds * 1000);

        $extraHeaders = is_array($options['headers'] ?? null) ? $options['headers'] : [];
        $extraHeaders['x-oxide-target-queue'] = $targetQueue;

        if ($this->delayStrategy === 'delayed_exchange') {
            $extraHeaders['x-delay'] = $delayMs;
            $publishOptions = $this->buildPublishOptions($jobId, $attempts, $extraHeaders, $options);
            $exchange = $this->delayExchange !== '' ? $this->delayExchange : $this->exchange;

            $this->transport->publish($exchange, $targetQueue, $payload, $publishOptions);

            return $jobId;
        }

        // Default 'ttl_dlx': the runtime declares a queue for this delay length, which dead-letters
        // the job back to the target queue.
        if ($this->delayExchange === '') {
            $publishOptions = $this->buildPublishOptions($jobId, $attempts, $extraHeaders, $options);
            $publishOptions['delay_ms'] = $delaySeconds * 1000;
            $exchange = is_string($options['exchange'] ?? null) ? $options['exchange'] : $this->exchange;

            $this->transport->publish($exchange, $targetQueue, $payload, $publishOptions);

            return $jobId;
        }

        // With a custom `delay_exchange` the application owns the delay topology: publish to
        // `{queue}{delayQueueSuffix}` with a per-message TTL. `mandatory` turns a missing queue
        // into an exception instead of a lost job.
        $publishOptions = $this->buildPublishOptions($jobId, $attempts, $extraHeaders, array_merge($options, [
            'expiration' => $delayMs,
            'mandatory' => true,
        ]));
        $delayRoutingKey = $targetQueue.$this->delayQueueSuffix;

        $this->transport->publish($this->delayExchange, $delayRoutingKey, $payload, $publishOptions);

        return $jobId;
    }

    /**
     * Republish a released/retried job with an incremented attempt counter and optional backoff delay.
     */
    public function republishForRetry(Delivery $delivery, string $payload, int $nextAttempts, int $delaySeconds = 0): void
    {
        $targetQueue = $delivery->queue !== '' ? $delivery->queue : $this->defaultQueue;
        $options = [
            'attempts' => max(1, $nextAttempts),
            // The original is acked after this, so the broker must have taken the copy.
            'confirm' => true,
            'headers' => [
                'x-oxide-retried-from-delivery-tag' => (string) $delivery->deliveryTag,
            ],
        ];

        if ($delaySeconds > 0) {
            $this->laterRaw($delaySeconds, $payload, $targetQueue, $options);
        } else {
            $this->pushRaw($payload, $targetQueue, $options + ['mandatory' => true]);
        }
    }

    /**
     * OxidePHP uses push-based AMQP consumption via `oxide_handle_amqp_delivery()`,
     * so synchronous `pop()` is intentionally a no-op.
     *
     * @param  string|null  $queue
     */
    public function pop($queue = null): null
    {
        return null;
    }

    public function getQueue(?string $queue = null): string
    {
        return $queue !== null && $queue !== '' ? $queue : $this->defaultQueue;
    }

    public function failedDisposition(): Disposition
    {
        return Disposition::tryFrom(strtolower($this->failedDisposition)) ?? Disposition::Ack;
    }

    public function transport(): AmqpTransport
    {
        return $this->transport;
    }

    public function setTransport(AmqpTransport $transport): void
    {
        $this->transport = $transport;
    }

    /**
     * @param  array<string, mixed>  $extraHeaders
     * @param  array<string, mixed>  $extraOptions
     * @return array<string, mixed>
     */
    private function buildPublishOptions(
        ?string $jobId,
        int $attempts,
        array $extraHeaders = [],
        array $extraOptions = [],
    ): array {
        $headers = array_merge($extraHeaders, [
            Delivery::QUEUE_JOB_HEADER => '1',
            Delivery::ATTEMPTS_HEADER => (string) $attempts,
        ]);
        $headers = $this->traceContext->injectIntoAmqpHeaders($headers);

        $publishOptions = [
            'content_type' => 'application/json',
            'type' => Delivery::QUEUE_JOB_TYPE,
            'delivery_mode' => $this->deliveryMode,
            'confirm' => (bool) ($extraOptions['confirm'] ?? $this->confirm),
            'mandatory' => (bool) ($extraOptions['mandatory'] ?? $this->mandatory),
            'headers' => $headers,
            'timestamp' => time(),
        ];

        if ($jobId !== null && $jobId !== '') {
            $publishOptions['message_id'] = $jobId;
        }

        if ($this->traceContext->requestId() !== null) {
            $publishOptions['correlation_id'] = $this->traceContext->requestId();
        }

        if ($this->serviceName !== '') {
            $publishOptions['app_id'] = $this->serviceName;
        }

        foreach (['expiration', 'priority', 'correlation_id', 'reply_to', 'content_encoding'] as $passthrough) {
            if (isset($extraOptions[$passthrough])) {
                $publishOptions[$passthrough] = $extraOptions[$passthrough];
            }
        }

        return $publishOptions;
    }

    private function extractPayloadId(string $payload): ?string
    {
        $decoded = json_decode($payload, true);
        if (! is_array($decoded)) {
            return null;
        }

        $id = $decoded['uuid'] ?? $decoded['id'] ?? null;

        return is_scalar($id) ? (string) $id : null;
    }
}
