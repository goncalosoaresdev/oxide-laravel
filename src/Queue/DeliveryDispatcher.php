<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Queue;

use Illuminate\Container\Container;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Queue\Events\JobExceptionOccurred;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Queue\Events\JobProcessing;
use Illuminate\Queue\Failed\FailedJobProviderInterface;
use Illuminate\Queue\MaxAttemptsExceededException;
use Illuminate\Queue\QueueManager;
use Illuminate\Support\Carbon;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Runtime\StateResetter;
use OxidePhp\Laravel\Runtime\TraceContext;
use Throwable;

/**
 * Unified AMQP delivery dispatcher invoked by `oxide_handle_amqp_delivery()`.
 *
 * Automatically detects and runs:
 *  1. Standard Laravel `ShouldQueue` jobs (with full retries, backoff, events, and `failed_jobs`).
 *  2. Registered domain event handlers (`config('oxide.amqp.handlers')` / `#[Consume]` attributes).
 *  3. Optional `OXIDE_AMQP_HANDLER` or Laravel's Event Dispatcher as fallback.
 */
final class DeliveryDispatcher
{
    public function __construct(
        private readonly Container $container,
        private readonly QueueManager $queueManager,
        private readonly EventRegistry $eventRegistry,
        private readonly TraceContext $traceContext,
        private readonly StateResetter $stateResetter,
        private readonly string $connectionName = 'oxide_amqp',
        private readonly ?string $fallbackHandler = null,
    ) {}

    /**
     * Handle a single delivery from `oxide_handle_amqp_delivery()` and return
     * the broker disposition (`ack`, `nack`, `requeue`, `reject`, or array).
     *
     * @param  array<string, mixed>|Delivery  $rawDelivery
     * @return string|array<string, mixed>
     */
    public function handle(array|Delivery $rawDelivery): string|array
    {
        $delivery = $rawDelivery instanceof Delivery ? $rawDelivery : Delivery::fromArray($rawDelivery);

        try {
            $this->traceContext->captureFromDelivery($delivery);

            if ($delivery->isLaravelQueueJob()) {
                return $this->handleLaravelJob($delivery)->value;
            }

            return $this->handleDomainEvent($delivery);
        } finally {
            $this->stateResetter->flush();
        }
    }

    private function handleLaravelJob(Delivery $delivery): Disposition
    {
        $queue = $this->queueManager->connection($this->connectionName);
        if (! $queue instanceof OxideQueue) {
            throw new \RuntimeException(
                sprintf('Queue connection [%s] must use the "oxide_amqp" driver.', $this->connectionName)
            );
        }

        $queueName = $delivery->queue !== '' ? $delivery->queue : $queue->getQueue();
        $job = new OxideJob(
            container: $this->container,
            oxideQueue: $queue,
            delivery: $delivery,
            connectionName: $this->connectionName,
            queue: $queueName,
        );

        $events = $this->container->bound(Dispatcher::class)
            ? $this->container->make(Dispatcher::class)
            : null;

        try {
            $this->checkMaxAttemptsBeforeFire($job);

            $events?->dispatch(new JobProcessing($this->connectionName, $job));

            $job->fire();

            if (! $job->isDeletedOrReleased() && ! $job->hasFailed()) {
                $job->delete();
            }

            $events?->dispatch(new JobProcessed($this->connectionName, $job));

            return $job->disposition();
        } catch (Throwable $e) {
            $events?->dispatch(new JobExceptionOccurred($this->connectionName, $job, $e));

            $this->handleJobException($job, $e);

            return $job->disposition();
        }
    }

    private function checkMaxAttemptsBeforeFire(OxideJob $job): void
    {
        $maxTries = $job->maxTries();
        $retryUntil = $job->retryUntil();

        if ($retryUntil !== null && Carbon::now()->getTimestamp() >= $retryUntil) {
            throw new MaxAttemptsExceededException(
                $job->resolveName().' has timed out (retryUntil exceeded).'
            );
        }

        if ($maxTries !== null && $maxTries > 0 && $job->attempts() > $maxTries) {
            throw new MaxAttemptsExceededException(
                $job->resolveName().' has been attempted too many times.'
            );
        }
    }

    private function handleJobException(OxideJob $job, Throwable $e): void
    {
        if ($job->isDeleted()) {
            return;
        }

        if ($job->hasFailed()) {
            $this->logFailedJob($job, $e);

            return;
        }

        $maxTries = $job->maxTries() ?? 1;
        $retryUntil = $job->retryUntil();
        $exceededTries = $maxTries > 0 && $job->attempts() >= $maxTries;
        $exceededTime = $retryUntil !== null && Carbon::now()->getTimestamp() >= $retryUntil;

        if ($e instanceof MaxAttemptsExceededException || $exceededTries || $exceededTime) {
            $job->fail($e);
            $this->logFailedJob($job, $e);

            return;
        }

        $backoff = $this->calculateBackoffSeconds($job);
        $job->release($backoff);
    }

    private function calculateBackoffSeconds(OxideJob $job): int
    {
        return $this->resolveBackoffSeconds($job->backoff(), $job->attempts());
    }

    private function resolveBackoffSeconds(mixed $backoff, int $attempts): int
    {
        if ($backoff === null || $backoff === '') {
            return 0;
        }

        if (is_int($backoff) || is_numeric($backoff)) {
            return max(0, (int) $backoff);
        }

        if (is_array($backoff)) {
            $parts = array_values(array_map('intval', $backoff));
        } elseif (is_string($backoff)) {
            $parts = array_map('intval', explode(',', $backoff));
        } else {
            return 0;
        }

        if ($parts === []) {
            return 0;
        }

        $index = max(0, $attempts - 1);
        $selected = $parts[$index] ?? end($parts);

        return max(0, (int) $selected);
    }

    private function logFailedJob(OxideJob $job, Throwable $e): void
    {
        if (! $this->container->bound('queue.failer')) {
            return;
        }

        $failer = $this->container->make('queue.failer');
        if ($failer instanceof FailedJobProviderInterface) {
            $failer->log(
                $this->connectionName,
                $job->getQueue(),
                $job->getRawBody(),
                $e
            );
        }
    }

    /**
     * @return string|array<string, mixed>
     */
    private function handleDomainEvent(Delivery $delivery): string|array
    {
        $payload = $delivery->payload();
        $handler = $this->eventRegistry->match($delivery);

        if ($handler !== null) {
            $result = $this->invokeHandler($handler, $delivery, $payload);

            return $this->normalizeDisposition($result);
        }

        if ($this->fallbackHandler !== null && $this->fallbackHandler !== '') {
            $result = $this->invokeHandler($this->fallbackHandler, $delivery, $payload);

            return $this->normalizeDisposition($result);
        }

        if ($this->container->bound('events')) {
            $events = $this->container->make('events');
            $responses = $events->dispatch($delivery->eventName(), [$payload, $delivery]);
            if (is_array($responses)) {
                foreach ($responses as $resp) {
                    if ($resp instanceof Disposition || is_string($resp) || is_bool($resp) || (is_array($resp) && array_key_exists('action', $resp))) {
                        return $this->normalizeDisposition($resp);
                    }
                }
            }
        }

        return Disposition::Ack->value;
    }

    private function invokeHandler(callable|string $handler, Delivery $delivery, mixed $payload): mixed
    {
        if (is_callable($handler)) {
            return $handler($delivery, $payload);
        }

        if (str_contains($handler, '@')) {
            [$class, $method] = explode('@', $handler, 2);
            $instance = $this->container->make($class);

            return $instance->{$method}($delivery, $payload);
        }

        $instance = $this->container->make($handler);

        return $instance($delivery, $payload);
    }

    /**
     * @return string|array<string, mixed>
     */
    private function normalizeDisposition(mixed $result): string|array
    {
        if ($result instanceof Disposition) {
            return $result->value;
        }
        if ($result === null || $result === true) {
            return Disposition::Ack->value;
        }
        if ($result === false) {
            return Disposition::Nack->value;
        }
        if (is_string($result)) {
            return $result;
        }
        if (is_array($result)) {
            return $result;
        }

        return Disposition::Ack->value;
    }
}
