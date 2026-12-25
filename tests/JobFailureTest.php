<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Closure;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Queue\Failed\FailedJobProviderInterface;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Exceptions;
use Mockery;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Tests\Fixtures\CallbackJob;
use RuntimeException;
use Throwable;
use WeakMap;

/**
 * Jobs have to fail and retry as they do with `php artisan queue:work`.
 */
final class JobFailureTest extends TestCase
{
    /** @var list<string> */
    private array $failedJobs = [];

    /** @var WeakMap<CallbackJob, array<string, mixed>> What was published for a job, for all of its attempts */
    private WeakMap $messages;

    protected function setUp(): void
    {
        parent::setUp();

        $this->messages = new WeakMap;
        $failer = Mockery::mock(FailedJobProviderInterface::class);
        $failer->shouldReceive('log')->andReturnUsing(function (string $connection, string $queue, string $payload, Throwable $e): string {
            $this->failedJobs[] = $e->getMessage();

            return '1';
        });
        $this->app->instance('queue.failer', $failer);
    }

    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);
        $app['config']->set('cache.default', 'array');
    }

    protected function tearDown(): void
    {
        CallbackJob::$callback = null;
        parent::tearDown();
    }

    /**
     * Run one attempt of the job.
     *
     * @param  Closure(CallbackJob): mixed  $callback
     * @return array{disposition: mixed, republished: int}
     */
    private function attempt(CallbackJob $job, Closure $callback, int $attempt = 1): array
    {
        CallbackJob::$callback = $callback;
        $fake = Oxide::fake();
        if (! isset($this->messages[$job])) {
            dispatch($job)->onQueue('orders');
            $this->messages[$job] = $fake->published('orders')[0];
            $fake->reset();
        }
        $message = $this->messages[$job];

        $disposition = $this->app->make(DeliveryDispatcher::class)->handle($this->deliveryFromPublished($message, [
            'headers' => array_merge($message['options']['headers'], [Delivery::ATTEMPTS_HEADER => (string) $attempt]),
        ]));

        return ['disposition' => $disposition, 'republished' => count($fake->published('orders'))];
    }

    private static function throwing(string $message = 'boom'): Closure
    {
        return static fn () => throw new RuntimeException($message);
    }

    public function test_exceptions_are_reported_when_the_job_is_retried_and_when_it_fails(): void
    {
        Exceptions::fake();

        $this->assertSame(1, $this->attempt(new CallbackJob(tries: 2), self::throwing())['republished']);
        Exceptions::assertReportedCount(1);
        $this->assertSame([], $this->failedJobs);

        $this->assertSame(0, $this->attempt(new CallbackJob(tries: 2), self::throwing(), attempt: 2)['republished']);
        Exceptions::assertReportedCount(2);
        $this->assertSame(['boom'], $this->failedJobs);
    }

    public function test_a_job_that_fails_itself_is_recorded_once(): void
    {
        $this->app['config']->set('queue.connections.oxide_amqp.failed_disposition', 'nack');

        $result = $this->attempt(new CallbackJob(tries: 3), static fn (CallbackJob $job) => $job->fail('gave up'));
        $this->assertSame(['disposition' => 'nack', 'republished' => 0], $result);

        $result = $this->attempt(new CallbackJob(tries: 3), static function (CallbackJob $job): void {
            $job->fail('gave up again');
            throw new RuntimeException('too late');
        });
        $this->assertSame(['disposition' => 'nack', 'republished' => 0], $result);
        $this->assertSame(['gave up', 'gave up again'], $this->failedJobs);
    }

    public function test_retry_until_replaces_the_number_of_tries(): void
    {
        $this->assertSame(1, $this->attempt(new CallbackJob(retryForSeconds: 60), self::throwing())['republished']);
        $this->assertSame(1, $this->attempt(new CallbackJob(tries: 2, retryForSeconds: 60), self::throwing(), attempt: 5)['republished']);
        $this->assertSame([], $this->failedJobs);

        $this->assertSame(0, $this->attempt(new CallbackJob(retryForSeconds: -1), self::throwing())['republished']);
        $this->assertCount(1, $this->failedJobs);
    }

    public function test_a_job_that_releases_itself_and_throws_is_queued_once(): void
    {
        $result = $this->attempt(new CallbackJob(tries: 3), static function (CallbackJob $job): void {
            $job->release(5);
            throw new RuntimeException('after the release');
        });

        $this->assertSame(['disposition' => 'ack', 'republished' => 1], $result);
    }

    public function test_max_exceptions_are_respected(): void
    {
        $job = new CallbackJob(tries: 10, maxExceptions: 2);

        $this->assertSame(1, $this->attempt($job, self::throwing())['republished']);
        $this->assertSame(0, $this->attempt($job, self::throwing(), attempt: 2)['republished']);
        $this->assertSame(['boom'], $this->failedJobs);
    }

    public function test_a_job_without_limits_runs_again_when_it_is_redelivered(): void
    {
        $runs = 0;
        $count = static function () use (&$runs): void {
            $runs++;
        };

        $this->attempt(new CallbackJob, $count, attempt: 2);
        $this->attempt(new CallbackJob(tries: 1), $count, attempt: 2);

        $this->assertSame(1, $runs);
        $this->assertCount(1, $this->failedJobs, 'the job with a limit has used it');
    }

    public function test_a_failure_that_cannot_be_recorded_is_left_to_the_runtime(): void
    {
        $failer = Mockery::mock(FailedJobProviderInterface::class);
        $failer->shouldReceive('log')->andThrow(new RuntimeException('database is down'));
        $this->app->instance('queue.failer', $failer);

        // The runtime then applies OXIDE_AMQP_ON_ERROR, instead of acknowledging a job that left no trace
        $this->expectExceptionMessage('database is down');
        $this->attempt(new CallbackJob, self::throwing());
    }

    public function test_events_can_be_faked_after_the_first_job(): void
    {
        $this->attempt(new CallbackJob, static fn () => null);
        Event::fake([JobProcessed::class]);
        $this->attempt(new CallbackJob, static fn () => null);

        Event::assertDispatchedTimes(JobProcessed::class, 1);
    }
}
