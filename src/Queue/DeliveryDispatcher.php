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
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Sleep;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use OxidePhp\Laravel\Amqp\Inbox;
use OxidePhp\Laravel\Amqp\OxideAmqp;
use OxidePhp\Laravel\Runtime\StateResetter;
use OxidePhp\Laravel\Runtime\TraceContext;
use Throwable;

/**
 * Unified AMQP delivery dispatcher invoked by `oxide_handle_amqp_delivery()`.
 *
 * Automatically detects and runs:
 *  1. Standard Laravel `ShouldQueue` jobs (with full retries, backoff, events, and `failed_jobs`).
 *  2. Registered domain event handlers (`config('oxide.amqp.handlers')` / `#[Consume]` attributes),
 *     retried with backoff when they throw and have more than one try.
 *  3. Optional `OXIDE_AMQP_HANDLER` or Laravel's Event Dispatcher as fallback.
 */
final class DeliveryDispatcher
{
    private bool $arrayDeliveries = false;

    /**
     * @param  array<string, mixed>  $eventConfig  The `oxide.amqp` config section.
     */
    public function __construct(
        private readonly Container $container,
        private readonly QueueManager $queueManager,
        private readonly EventRegistry $eventRegistry,
        private readonly TraceContext $traceContext,
        private readonly StateResetter $stateResetter,
        private readonly string $connectionName = 'oxide_amqp',
        private readonly ?string $fallbackHandler = null,
        private readonly ?OxideAmqp $amqp = null,
        private readonly array $eventConfig = [],
    ) {}

    /**
     * Pass plain arrays instead of `Delivery` objects to `OXIDE_AMQP_HANDLER` and Laravel event
     * listeners. The runtime's own `laravel-amqp-worker.php` always did, and hands over to this
     * class when the package is installed.
     */
    public function withArrayDeliveries(): self
    {
        $this->arrayDeliveries = true;

        return $this;
    }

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
        $route = $this->eventRegistry->matchRoute($delivery);

        try {
            if ($route['idempotent'] ?? false) {
                return $this->runOnce($route['handler'], $delivery);
            }

            return $this->runEventHandler($route['handler'] ?? null, $delivery);
        } catch (Throwable $e) {
            return $this->handleEventException($delivery, $e, $route['tries'] ?? null, $route['backoff'] ?? null)->value;
        }
    }

    /**
     * @return string|array<string, mixed>
     */
    private function runOnce(callable|string $handler, Delivery $delivery): string|array
    {
        if ($delivery->messageId === '') {
            Log::warning('AMQP event has no message_id, so duplicates cannot be detected', [
                'event' => $delivery->eventName(),
                'queue' => $delivery->queue,
            ]);

            return $this->runEventHandler($handler, $delivery);
        }

        return $this->container->make(Inbox::class)->once(
            $delivery,
            fn (): string|array => $this->runEventHandler($handler, $delivery),
        ) ?? Disposition::Ack->value;
    }

    /**
     * @return string|array<string, mixed>
     */
    private function runEventHandler(callable|string|null $handler, Delivery $delivery): string|array
    {
        $payload = $delivery->payload();

        if ($handler !== null) {
            return $this->normalizeDisposition($this->invokeHandler($handler, $delivery, $payload));
        }

        $rawOrTyped = $this->arrayDeliveries ? $delivery->toArray() : $delivery;

        if ($this->fallbackHandler !== null && $this->fallbackHandler !== '') {
            return $this->normalizeDisposition($this->invokeHandler($this->fallbackHandler, $rawOrTyped, $payload));
        }

        $events = $this->container->bound('events') ? $this->container->make('events') : null;
        if ($events === null || ! $events->hasListeners($delivery->eventName())) {
            return $this->handleUnhandledEvent($delivery)->value;
        }

        $responses = $events->dispatch($delivery->eventName(), [$payload, $rawOrTyped]);
        if (is_array($responses)) {
            foreach ($responses as $resp) {
                if ($resp instanceof Disposition || is_string($resp) || is_bool($resp) || (is_array($resp) && array_key_exists('action', $resp))) {
                    return $this->normalizeDisposition($resp);
                }
            }
        }

        return Disposition::Ack->value;
    }

    private function handleUnhandledEvent(Delivery $delivery): Disposition
    {
        $policy = $this->eventConfig['unhandled'] ?? 'ack';
        if ($policy !== 'log' && $policy !== 'reject') {
            return Disposition::Ack;
        }

        Log::warning('No handler for AMQP event', [
            'event' => $delivery->eventName(),
            'routing_key' => $delivery->routingKey,
            'queue' => $delivery->queue,
            'message_id' => $delivery->messageId,
        ]);

        return $policy === 'reject' ? Disposition::Reject : Disposition::Ack;
    }

    /**
     * @param  int|list<int>|null  $backoff
     */
    private function handleEventException(Delivery $delivery, Throwable $e, ?int $tries, int|array|null $backoff): Disposition
    {
        $retry = is_array($this->eventConfig['retry'] ?? null) ? $this->eventConfig['retry'] : [];
        $tries ??= (int) ($retry['tries'] ?? 1);

        // Without retries the runtime decides (`OXIDE_AMQP_ON_ERROR`) and counts the error.
        if ($tries <= 1 || $this->amqp === null || $delivery->queue === '') {
            throw $e;
        }

        report($e);

        $attempts = $delivery->attempts();
        if ($attempts >= $tries) {
            Log::error('AMQP event failed after its last try', [
                'event' => $delivery->eventName(),
                'queue' => $delivery->queue,
                'message_id' => $delivery->messageId,
                'attempts' => $attempts,
            ]);

            // Goes to the queue's dead-letter exchange.
            return Disposition::Nack;
        }

        try {
            $this->amqp->retry($delivery, $this->resolveBackoffSeconds($backoff ?? $retry['backoff'] ?? null, $attempts));
        } catch (AmqpPublishException $publishError) {
            report($publishError);
            // The broker redelivers at once; do not spin while it keeps refusing the retry.
            Sleep::for(1)->second();

            return Disposition::Requeue;
        }

        return Disposition::Ack;
    }

    /**
     * @param  Delivery|array<string, mixed>  $delivery
     */
    private function invokeHandler(callable|string $handler, Delivery|array $delivery, mixed $payload): mixed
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
