<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Closure;
use Illuminate\Auth\GenericUser;
use Illuminate\Container\Container;
use Illuminate\Contracts\Auth\Guard;
use Illuminate\Foundation\Application;
use Illuminate\Http\Request;
use Illuminate\Http\Response;
use Illuminate\Routing\RouteCollection;
use Illuminate\Routing\Router;
use Illuminate\Support\Facades\Auth;
use Illuminate\Support\Facades\Context;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Facades\Log;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Http\Middleware\PropagateTraceContext;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Runtime\StateResetter;
use OxidePhp\Laravel\Runtime\TraceContext;
use OxidePhp\Laravel\Tests\Fixtures\CallbackJob;
use OxidePhp\Laravel\Tests\Fixtures\SampleJob;
use OxidePhp\Laravel\Tests\Fixtures\StatefulController;
use OxidePhp\Laravel\Tests\Fixtures\Tenant;
use PHPUnit\Framework\Attributes\DataProvider;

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

    /**
     * @param  callable(Application): void  $bind
     */
    #[DataProvider('scopedBindings')]
    public function test_facades_of_scoped_bindings_do_not_keep_data_after_a_delivery(callable $bind, string $accessor): void
    {
        $bind($this->app);
        $facade = new class extends Facade
        {
            public static string $accessor = '';

            protected static function getFacadeAccessor(): string
            {
                return self::$accessor;
            }
        };
        $facade::$accessor = $accessor;

        $fake = Oxide::fake();
        SampleJob::dispatch('job')->onQueue('orders');

        $first = $facade::getFacadeRoot();
        $this->assertInstanceOf(Tenant::class, $first);
        $first->id = 'tenant-42';

        $this->app->make(DeliveryDispatcher::class)->handle($this->deliveryFromPublished($fake->published('orders')[0]));

        $second = $facade::getFacadeRoot();
        $this->assertInstanceOf(Tenant::class, $second);
        $this->assertNull($second->id);
        $this->assertSame($this->app->make(Tenant::class), $second);
    }

    /**
     * @return array<string, array{callable(Application): void, string}>
     */
    public static function scopedBindings(): array
    {
        return [
            'class name' => [static function (Application $app): void {
                $app->scoped(Tenant::class);
            }, Tenant::class],
            'alias' => [static function (Application $app): void {
                $app->scoped(Tenant::class);
                $app->alias(Tenant::class, 'tenant');
            }, 'tenant'],
            'closure with a return type' => [static function (Application $app): void {
                $app->scoped(static fn (): Tenant => new Tenant);
            }, Tenant::class],
        ];
    }

    /**
     * @param  callable(): mixed  $callback
     */
    private function deliver(callable $callback): mixed
    {
        $result = null;
        CallbackJob::$callback = static function () use ($callback, &$result): void {
            $result = $callback();
        };
        $fake = Oxide::fake();
        CallbackJob::dispatch()->onQueue('orders');
        $this->app->make(DeliveryDispatcher::class)->handle($this->deliveryFromPublished($fake->published('orders')[0]));
        CallbackJob::$callback = null;

        return $result;
    }

    public function test_once_values_do_not_reach_the_next_delivery(): void
    {
        foreach (['a', 'b'] as $tenant) {
            CallbackJob::$tenant = $tenant;
            $this->assertSame($tenant, $this->deliver(static fn () => CallbackJob::currentTenant()));
        }
    }

    public function test_shared_log_context_does_not_reach_the_next_delivery(): void
    {
        $this->deliver(static fn () => Log::shareContext(['tenant' => 'a']));
        $this->assertSame([], $this->deliver(static fn () => Log::sharedContext()));
    }

    public function test_an_injected_guard_does_not_keep_the_user_of_an_earlier_delivery(): void
    {
        $guards = Closure::bind(static fn (Container $app): int => count($app->reboundCallbacks['request'] ?? []), null, Container::class);
        $left = [];
        foreach (['a', null, 'b'] as $user) {
            $seen = $this->deliver(static function () use ($user): array {
                $before = app(Guard::class)->id();
                if ($user !== null) {
                    Auth::setUser(new GenericUser(['id' => $user]));
                }

                return [$before, app(Guard::class)->id(), Auth::id()];
            });
            $this->assertSame([null, $user, $user], $seen);
            $left[] = $guards($this->app);
        }
        $this->assertSame([$left[0], $left[0], $left[0]], $left, 'Old guards stay in memory');
    }

    public function test_query_durations_are_counted_per_delivery(): void
    {
        $this->app['config']->set('database.default', 'testing');
        $slow = 0;
        DB::connection()->whenQueryingForLongerThan(100, static function () use (&$slow): void {
            $slow++;
        });

        foreach ([60.0, 60.0, 60.0] as $milliseconds) {
            $this->deliver(static fn () => DB::connection()->logQuery('select 1', [], $milliseconds));
        }
        $this->assertSame(0, $slow);

        foreach ([150.0, 150.0] as $milliseconds) {
            $this->deliver(static fn () => DB::connection()->logQuery('select 1', [], $milliseconds));
        }
        $this->assertSame(2, $slow);
    }

    public function test_trace_does_not_reach_the_next_http_request(): void
    {
        $fake = Oxide::fake();
        $request = Request::create('/traced', 'GET', server: ['HTTP_X_REQUEST_ID' => 'req-1']);
        $this->app->make(PropagateTraceContext::class)->handle($request, static function (): Response {
            CallbackJob::dispatch()->onQueue('traced');

            return new Response('ok');
        });

        // The runtime's HTTP workers do this between requests. The next route does not use the middleware.
        $this->app->forgetScopedInstances();
        CallbackJob::dispatch()->onQueue('untraced');

        $this->assertSame('req-1', $fake->published('traced')[0]['options']['correlation_id'] ?? null);
        $this->assertArrayNotHasKey('x-request-id', $fake->published('untraced')[0]['options']['headers']);
        $this->assertEmpty($fake->published('untraced')[0]['options']['correlation_id'] ?? null);
    }

    public function test_state_resetter_flushes_route_controllers_between_requests(): void
    {
        /** @var Router $router */
        $router = $this->app->make('router');
        $route = $router->get('/stateful', [StatefulController::class, 'index']);

        $first = json_decode((string) $router->dispatch(Request::create('/stateful', 'GET'))->getContent(), true);
        $this->assertSame(1, $first['calls']);
        $this->assertInstanceOf(StatefulController::class, $route->controller);

        /** @var StateResetter $resetter */
        $resetter = $this->app->make(StateResetter::class);
        $resetter->flush();

        $this->assertNull($route->controller);
        $this->assertNull($route->computedMiddleware);

        $second = json_decode((string) $router->dispatch(Request::create('/stateful', 'GET'))->getContent(), true);
        $this->assertSame(1, $second['calls']);
        $this->assertNotSame($first['instance_id'], $second['instance_id']);
    }

    public function test_state_resetter_flushes_compiled_route_controllers(): void
    {
        /** @var Router $router */
        $router = $this->app->make('router');
        $router->get('/compiled-stateful', [StatefulController::class, 'index'])->name('compiled.stateful');

        $routes = $router->getRoutes();
        $this->assertInstanceOf(RouteCollection::class, $routes);
        $router->setCompiledRoutes($routes->compile());

        $first = json_decode((string) $router->dispatch(Request::create('/compiled-stateful', 'GET'))->getContent(), true);
        $this->assertSame(1, $first['calls']);

        /** @var StateResetter $resetter */
        $resetter = $this->app->make(StateResetter::class);
        $resetter->flush();

        $currentRoute = $router->current();
        $this->assertNotNull($currentRoute);
        $this->assertNull($currentRoute->controller);
        $this->assertNull($currentRoute->computedMiddleware);

        $second = json_decode((string) $router->dispatch(Request::create('/compiled-stateful', 'GET'))->getContent(), true);
        $this->assertSame(1, $second['calls']);
        $this->assertNotSame($first['instance_id'], $second['instance_id']);
    }

    public function test_state_resetter_respects_disabled_flush_route_controllers_option(): void
    {
        /** @var Router $router */
        $router = $this->app->make('router');
        $router->get('/stateful-keep', [StatefulController::class, 'index']);

        $first = json_decode((string) $router->dispatch(Request::create('/stateful-keep', 'GET'))->getContent(), true);
        $this->assertSame(1, $first['calls']);

        $resetter = new StateResetter($this->app, $this->app->make(TraceContext::class), [
            'flush_route_controllers' => false,
        ]);
        $resetter->flush();

        $second = json_decode((string) $router->dispatch(Request::create('/stateful-keep', 'GET'))->getContent(), true);
        $this->assertSame(2, $second['calls']);
        $this->assertSame($first['instance_id'], $second['instance_id']);
    }
}
