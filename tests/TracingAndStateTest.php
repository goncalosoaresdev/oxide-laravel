<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Illuminate\Http\Request;
use Illuminate\Http\Response;
use Illuminate\Support\Facades\Context;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Http\Middleware\PropagateTraceContext;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Runtime\StateResetter;
use OxidePhp\Laravel\Runtime\TraceContext;
use OxidePhp\Laravel\Tests\Fixtures\SampleJob;

final class TracingAndStateTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        SampleJob::reset();
    }

    public function test_trace_context_propagates_from_http_request_to_queue_job_and_flushes_after_delivery(): void
    {
        $fake = Oxide::fake();

        $traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
        $request = Request::create('/api/orders', 'POST', [], [], [], [
            'HTTP_X_REQUEST_ID' => 'req-abc-123',
            'HTTP_TRACEPARENT' => $traceparent,
        ]);

        /** @var PropagateTraceContext $middleware */
        $middleware = $this->app->make(PropagateTraceContext::class);

        $response = $middleware->handle($request, static function (): Response {
            SampleJob::dispatch('traced-job')->onQueue('orders');

            return new Response('ok', 200);
        });

        $this->assertSame('req-abc-123', $response->headers->get('X-Request-Id'));
        $this->assertSame($traceparent, $response->headers->get('traceparent'));

        $published = $fake->published('orders')[0];
        $this->assertSame('req-abc-123', $published['options']['correlation_id']);
        $this->assertSame('req-abc-123', $published['options']['headers']['x-request-id']);
        $this->assertSame($traceparent, $published['options']['headers']['traceparent']);

        // Simulate HTTP request finishing and worker flushing state before AMQP worker handles delivery
        /** @var StateResetter $resetter */
        $resetter = $this->app->make(StateResetter::class);
        $resetter->flush();

        $this->assertNull(Context::get('request_id'));
        $this->assertNull(Context::get('traceparent'));

        /** @var DeliveryDispatcher $dispatcher */
        $dispatcher = $this->app->make(DeliveryDispatcher::class);
        $dispatcher->handle($this->deliveryFromPublished($published));

        // Job observed the propagated trace context during execution
        $this->assertCount(1, SampleJob::$handled);
        $this->assertSame('req-abc-123', SampleJob::$handled[0]['request_id']);
        $this->assertSame($traceparent, SampleJob::$handled[0]['traceparent']);

        // StateResetter flushed Context & TraceContext in finally after delivery
        $this->assertNull(Context::get('request_id'));
        $this->assertNull(Context::get('traceparent'));
        $this->assertNull($this->app->make(TraceContext::class)->requestId());
    }

    public function test_state_resetter_resets_locale_context_and_runs_custom_hooks(): void
    {
        $hookCalled = false;

        /** @var StateResetter $resetter */
        $resetter = $this->app->make(StateResetter::class);
        $resetter->addHook(static function () use (&$hookCalled): void {
            $hookCalled = true;
        });

        $originalLocale = $this->app->getLocale();
        $this->app->setLocale('pt');
        Context::add('tenant_id', 'tenant-42');

        $resetter->flush();

        $this->assertSame($originalLocale, $this->app->getLocale());
        $this->assertNull(Context::get('tenant_id'));
        $this->assertTrue($hookCalled);
    }
}
