<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Illuminate\Http\Client\Request;
use Illuminate\Support\Facades\Http;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Tests\Fixtures\TypedConsumer;

final class TopologyCommandTest extends TestCase
{
    /** @var array<string, mixed> Existing objects by API path. */
    private array $broker = [];

    /** @var list<array{string, string, array<string, mixed>}> */
    private array $writes = [];

    protected function setUp(): void
    {
        parent::setUp();
        $this->app['config']->set('oxide.management', ['amqp_url' => 'amqp://app:pass@rabbit']);
        $this->app['config']->set('oxide.queue.default', 'billing');

        Http::preventStrayRequests();
        Http::fake(['http://rabbit:15672/api/*' => function (Request $request) {
            $path = substr($request->url(), strlen('http://rabbit:15672/api/'));
            if ($request->method() === 'GET') {
                return isset($this->broker[$path]) ? Http::response($this->broker[$path]) : Http::response(['error' => 'Object Not Found'], 404);
            }
            $this->writes[] = [$request->method(), $path, json_decode($request->body(), true)];

            return Http::response(null, 201);
        }]);
    }

    private function registry(): EventRegistry
    {
        return $this->app->make(EventRegistry::class);
    }

    public function test_it_shows_first_and_creates_with_apply(): void
    {
        $this->registry()->registerConsumer(TypedConsumer::class)->on('payment.*', 'Handler');

        $this->artisan('oxide:topology')->expectsOutputToContain('Missing quorum queue [billing]')->assertSuccessful();
        $this->assertSame([], $this->writes);

        $this->artisan('oxide:topology --apply')->assertSuccessful();
        $this->assertSame([
            ['PUT', 'queues/%2F/billing.dlq', ['durable' => true, 'arguments' => ['x-queue-type' => 'quorum']]],
            ['PUT', 'exchanges/%2F/domain.events', ['type' => 'topic', 'durable' => true]],
            ['PUT', 'exchanges/%2F/orders', ['type' => 'topic', 'durable' => true]],
            ['PUT', 'queues/%2F/billing', ['durable' => true, 'arguments' => [
                'x-queue-type' => 'quorum', 'x-dead-letter-exchange' => '', 'x-dead-letter-routing-key' => 'billing.dlq',
            ]]],
            ['POST', 'bindings/%2F/e/domain.events/q/billing', ['routing_key' => 'order.created', 'arguments' => []]],
            ['POST', 'bindings/%2F/e/domain.events/q/billing', ['routing_key' => 'payment.#', 'arguments' => []]],
            ['POST', 'bindings/%2F/e/orders/q/billing', ['routing_key' => 'order.created', 'arguments' => []]],
        ], $this->writes);
    }

    public function test_it_leaves_what_exists_and_warns(): void
    {
        $this->registry()->on('order.created', 'Handler')->on('order*', 'Handler')->addRoute(null, 'OrderPaid', null, 'Handler');
        $this->broker = [
            'exchanges/%2F/domain.events' => ['type' => 'topic'],
            'queues/%2F/billing' => ['arguments' => [], 'policy' => 'ttl'],
            'queues/%2F/billing.dlq' => ['arguments' => []],
            'queues/%2F/billing/bindings' => [
                ['source' => '', 'routing_key' => 'billing'],
                ['source' => 'domain.events', 'routing_key' => 'order.created'],
                ['source' => 'domain.events', 'routing_key' => 'order.old'],
            ],
        ];

        $this->artisan('oxide:topology --apply')
            ->expectsOutputToContain('for [order*]')
            ->expectsOutputToContain('for type [OrderPaid]')
            ->expectsOutputToContain('has no dead-letter exchange')
            ->expectsOutputToContain('rabbitmqctl set_policy')
            ->expectsOutputToContain('add these settings to [ttl]')
            ->expectsOutputToContain('order.old --> [billing] has no handler')
            ->expectsOutputToContain('Nothing to create')
            ->assertSuccessful();
        $this->assertSame([], $this->writes);
    }

    public function test_a_handler_needs_one_queue(): void
    {
        $this->app['config']->set('oxide.queue.default', 'a,b');
        $this->registry()->on('order.created', 'Handler');

        $this->artisan('oxide:topology')->expectsOutputToContain('Cannot tell which queue')->assertFailed();
        $this->artisan('oxide:topology --queue=a')->expectsOutputToContain('Missing quorum queue [a]')->assertSuccessful();
    }
}
