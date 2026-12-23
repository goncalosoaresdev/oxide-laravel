<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Queue\Events\JobProcessing;
use Illuminate\Queue\Failed\FailedJobProviderInterface;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Sleep;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Tests\Fixtures\FailingJob;
use OxidePhp\Laravel\Tests\Fixtures\SampleJob;
use Throwable;

final class QueueDriverTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        SampleJob::reset();
        FailingJob::reset();
    }

    public function test_dispatch_publishes_laravel_job_payload_and_executes_end_to_end(): void
    {
        $fake = Oxide::fake();
        $firedEvents = [];
        Event::listen(JobProcessing::class, static function () use (&$firedEvents): void {
            $firedEvents[] = 'processing';
        });
        Event::listen(JobProcessed::class, static function () use (&$firedEvents): void {
            $firedEvents[] = 'processed';
        });

        SampleJob::dispatch('invoice-42')->onQueue('billing');

        $fake->assertPublishedTimes('billing', 1);
        $published = $fake->published('billing')[0];

        $this->assertSame('', $published['exchange']);
        $this->assertSame('application/json', $published['options']['content_type']);
        $this->assertSame(Delivery::QUEUE_JOB_TYPE, $published['options']['type']);
        $this->assertSame('billing-service', $published['options']['app_id']);
        $this->assertSame('1', $published['options']['headers'][Delivery::QUEUE_JOB_HEADER]);
        $this->assertSame('1', $published['options']['headers'][Delivery::ATTEMPTS_HEADER]);
        $this->assertTrue($published['options']['confirm']);
        $this->assertSame(2, $published['options']['delivery_mode']);

        /** @var DeliveryDispatcher $dispatcher */
        $dispatcher = $this->app->make(DeliveryDispatcher::class);
        $disposition = $dispatcher->handle($this->deliveryFromPublished($published));

        $this->assertSame('ack', $disposition);
        $this->assertCount(1, SampleJob::$handled);
        $this->assertSame('invoice-42', SampleJob::$handled[0]['value']);
        $this->assertSame(['processing', 'processed'], $firedEvents);
    }

    public function test_delayed_dispatch_uses_ttl_dlx_strategy_by_default(): void
    {
        $fake = Oxide::fake();

        SampleJob::dispatch('later-job')->onQueue('emails')->delay(45);

        $fake->assertPublishedTimes('emails', 1);
        $published = $fake->published('emails')[0];

        $this->assertSame(45000, $published['options']['delay_ms']);
        $this->assertArrayNotHasKey('expiration', $published['options']);
        $this->assertSame('emails', $published['options']['headers']['x-oxide-target-queue']);
    }

    public function test_ttl_dlx_with_custom_delay_exchange_reports_missing_queues(): void
    {
        $this->app['config']->set('queue.connections.oxide_amqp.delay_exchange', 'jobs.wait');
        $fake = Oxide::fake();

        SampleJob::dispatch('later-job')->onQueue('emails')->delay(45);

        $published = $fake->published('emails.delayed', 'jobs.wait')[0];
        $this->assertSame('45000', $published['options']['expiration']);
        $this->assertTrue($published['options']['mandatory']);
        $this->assertArrayNotHasKey('delay_ms', $published['options']);
    }

    public function test_delayed_dispatch_supports_delayed_exchange_strategy(): void
    {
        $this->app['config']->set('queue.connections.oxide_amqp.delay_strategy', 'delayed_exchange');
        $this->app['config']->set('queue.connections.oxide_amqp.delay_exchange', 'jobs.delayed');

        $fake = Oxide::fake();

        SampleJob::dispatch('delayed-ex-job')->onQueue('emails')->delay(15);

        $fake->assertPublishedTimes('emails', 1, exchange: 'jobs.delayed');
        $published = $fake->published('emails', 'jobs.delayed')[0];

        $this->assertSame('15000', $published['options']['headers']['x-delay']);
        $this->assertArrayNotHasKey('expiration', $published['options']);
    }

    public function test_failed_attempt_under_max_tries_republishes_with_backoff_and_acks_original(): void
    {
        $fake = Oxide::fake();

        FailingJob::dispatch('transient-network-error')->onQueue('orders');
        $initial = $fake->published('orders')[0];
        $fake->reset();

        /** @var DeliveryDispatcher $dispatcher */
        $dispatcher = $this->app->make(DeliveryDispatcher::class);
        $disposition = $dispatcher->handle($this->deliveryFromPublished($initial));

        // Original delivery is ACKed after republishing attempt #2 with a 10s delay
        $this->assertSame('ack', $disposition);
        $this->assertSame([], FailingJob::$failedReasons);

        $fake->assertPublishedTimes('orders', 1);
        $retryMsg = $fake->published('orders')[0];
        $this->assertSame('2', $retryMsg['options']['headers'][Delivery::ATTEMPTS_HEADER]);
        $this->assertSame(10000, $retryMsg['options']['delay_ms']);
        $this->assertTrue($retryMsg['options']['confirm']);
    }

    public function test_failed_retry_publish_requeues_the_original(): void
    {
        Sleep::fake();
        $fake = Oxide::fake();

        FailingJob::dispatch('transient-network-error')->onQueue('orders');
        $initial = $fake->published('orders')[0];
        $fake->reset();
        $fake->shouldFailWith('broker unavailable');

        $disposition = $this->app->make(DeliveryDispatcher::class)->handle($this->deliveryFromPublished($initial));

        $this->assertSame('requeue', $disposition);
        $this->assertSame([], FailingJob::$failedReasons);
        Sleep::assertSleptTimes(1);
    }

    public function test_job_exceeding_max_tries_logs_to_failed_jobs_and_honors_failed_disposition(): void
    {
        $this->app['config']->set('queue.connections.oxide_amqp.failed_disposition', 'nack');
        $fake = Oxide::fake();

        $loggedFailures = [];
        $this->app->instance('queue.failer', new class($loggedFailures) implements FailedJobProviderInterface
        {
            /** @param list<array<string, mixed>> $logged */
            public function __construct(private array &$logged) {}

            public function log($connection, $queue, $payload, $exception): string
            {
                $this->logged[] = [
                    'connection' => $connection,
                    'queue' => $queue,
                    'exception' => $exception->getMessage(),
                ];

                return 'failed-1';
            }

            public function all(): array
            {
                return [];
            }

            public function find($id): mixed
            {
                return null;
            }

            public function forget($id): bool
            {
                return true;
            }

            public function flush($hours = null): void {}

            public function ids($queue = null): array
            {
                return [];
            }
        });

        $jobFailedEvents = 0;
        Event::listen(JobFailed::class, static function () use (&$jobFailedEvents): void {
            $jobFailedEvents++;
        });

        FailingJob::dispatch('fatal-error')->onQueue('orders');
        $initial = $fake->published('orders')[0];
        $fake->reset();

        // Simulate final attempt (3 of 3)
        $delivery = $this->deliveryFromPublished($initial, [
            'headers' => array_merge($initial['options']['headers'], [
                Delivery::ATTEMPTS_HEADER => '3',
            ]),
        ]);

        /** @var DeliveryDispatcher $dispatcher */
        $dispatcher = $this->app->make(DeliveryDispatcher::class);
        $disposition = $dispatcher->handle($delivery);

        $this->assertSame('nack', $disposition);
        $this->assertSame(['fatal-error'], FailingJob::$failedReasons);
        $this->assertSame(1, $jobFailedEvents);
        $this->assertCount(1, $loggedFailures);
        $this->assertSame('oxide_amqp', $loggedFailures[0]['connection']);
        $this->assertSame('orders', $loggedFailures[0]['queue']);
        $fake->assertNothingPublished();
    }
}
