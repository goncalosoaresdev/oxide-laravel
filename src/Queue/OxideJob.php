<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Queue;

use Illuminate\Container\Container;
use Illuminate\Contracts\Queue\Job as JobContract;
use Illuminate\Queue\Jobs\Job;
use Illuminate\Queue\ManuallyFailedException;
use Illuminate\Support\Sleep;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use Throwable;

/**
 * Laravel Queue Job wrapper around an OxidePHP RabbitMQ/AMQP delivery.
 *
 * Tracks the broker disposition (`ack`, `nack`, `requeue`, `reject`) to return
 * to OxidePHP's Rust `oxide-amqp` layer once Laravel finishes executing the job.
 */
class OxideJob extends Job implements JobContract
{
    private Disposition $disposition = Disposition::Ack;

    private ?Throwable $failure = null;

    public function __construct(
        Container $container,
        private readonly OxideQueue $oxideQueue,
        private readonly Delivery $delivery,
        string $connectionName,
        string $queue,
    ) {
        $this->container = $container;
        $this->connectionName = $connectionName;
        $this->queue = $queue;
    }

    public function getJobId(): string
    {
        $payload = $this->payload();
        $id = $payload['uuid'] ?? $payload['id'] ?? null;
        if (is_scalar($id) && (string) $id !== '') {
            return (string) $id;
        }

        if ($this->delivery->messageId !== '') {
            return $this->delivery->messageId;
        }

        return (string) $this->delivery->deliveryTag;
    }

    public function getRawBody(): string
    {
        return $this->delivery->body;
    }

    public function attempts(): int
    {
        return $this->delivery->attempts();
    }

    public function delete(): void
    {
        parent::delete();
        $this->disposition = Disposition::Ack;
    }

    /**
     * Release the job back onto the queue for retry after `$delay` seconds.
     *
     * Republishes the payload with an incremented `x-oxide-attempts` counter
     * (and optional delay) and ACKs the current delivery so RabbitMQ does not
     * hot-loop redeliver the original message. If the republish fails, the original
     * is requeued instead, so the job is never lost.
     *
     * @param  int  $delay
     */
    public function release($delay = 0): void
    {
        parent::release($delay);

        try {
            $this->oxideQueue->republishForRetry(
                delivery: $this->delivery,
                payload: $this->getRawBody(),
                nextAttempts: $this->attempts() + 1,
                delaySeconds: max(0, (int) $delay),
            );
        } catch (AmqpPublishException $e) {
            report($e);
            // The broker redelivers at once; do not spin while it keeps refusing the retry.
            Sleep::for(1)->second();
            $this->disposition = Disposition::Requeue;

            return;
        }

        $this->disposition = Disposition::Ack;
    }

    /**
     * Mark the job as permanently failed and set broker disposition per config.
     *
     * @param  Throwable|null  $e
     */
    public function fail($e = null): void
    {
        if (! $this->isDeleted()) {
            $this->failure = $e ?? new ManuallyFailedException;
        }

        try {
            parent::fail($e);
        } finally {
            $this->disposition = $this->oxideQueue->failedDisposition();
        }
    }

    /**
     * Why the job failed for good, or null if it did not.
     */
    public function failure(): ?Throwable
    {
        return $this->failure;
    }

    public function setDisposition(Disposition $disposition): void
    {
        $this->disposition = $disposition;
    }

    public function disposition(): Disposition
    {
        return $this->disposition;
    }

    public function delivery(): Delivery
    {
        return $this->delivery;
    }
}
