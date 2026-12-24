<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Sleep;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Amqp\FakeAmqpTransport;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Tests\Fixtures\FlakyConsumer;
use RuntimeException;

final class EventRetryTest extends TestCase
{
    private FakeAmqpTransport $fake;

    protected function setUp(): void
    {
        parent::setUp();
        FlakyConsumer::$received = [];
        $this->fake = Oxide::fake();
        $this->app->make(EventRegistry::class)->registerConsumer(FlakyConsumer::class);
    }

    public function test_a_throwing_handler_is_retried_with_backoff_on_its_own_queue_only(): void
    {
        $first = $this->event('order.paid', ['headers' => [
            'traceparent' => '00-abc-def-01',
            'x-death' => '',
            'x-first-death-queue' => 'elsewhere',
            'x-delivery-count' => '0',
        ]]);

        $this->assertSame('ack', $this->dispatch($first));

        $retry = $this->fake->published()[0];
        $this->assertSame('', $retry['exchange']);
        $this->assertSame('billing.events', $retry['routing_key']);
        $this->assertSame($first['body'], $retry['body']);
        $this->assertSame(5000, $retry['options']['delay_ms']);
        $this->assertTrue($retry['options']['confirm']);
        $this->assertTrue($retry['options']['mandatory']);
        $this->assertSame('msg-1', $retry['options']['message_id']);
        $this->assertArrayNotHasKey('user_id', $retry['options']);
        $this->assertSame([
            'traceparent' => '00-abc-def-01',
            'x-oxide-attempts' => '2',
            'x-oxide-original-exchange' => 'domain.events',
            'x-oxide-original-routing-key' => 'order.paid',
        ], $retry['options']['headers']);

        // The second try comes back through the default exchange but still matches the handler.
        $this->assertSame('ack', $this->dispatch($this->deliveryFromPublished($retry)));
        $this->assertSame('order.paid', FlakyConsumer::$received[1]->routingKey);
        $this->assertSame('domain.events', FlakyConsumer::$received[1]->exchange);
        $second = $this->fake->published()[1];
        $this->assertSame(30000, $second['options']['delay_ms']);

        // The third is the last.
        $this->assertSame('nack', $this->dispatch($this->deliveryFromPublished($second)));
        $this->assertCount(3, FlakyConsumer::$received);
        $this->assertCount(2, $this->fake->published());
    }

    public function test_a_handler_without_retries_still_throws_to_the_runtime(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('no retries configured');

        $this->dispatch($this->event('order.single'));
    }

    public function test_config_sets_the_default_retries(): void
    {
        $this->app['config']->set('oxide.amqp.retry', ['tries' => 2, 'backoff' => '7,9']);

        $this->assertSame('ack', $this->dispatch($this->event('order.single')));
        $this->assertSame(7000, $this->fake->published()[0]['options']['delay_ms']);
    }

    public function test_the_event_is_requeued_when_the_retry_cannot_be_published(): void
    {
        Sleep::fake();
        $this->fake->shouldFailWith('broker is down');

        $this->assertSame('requeue', $this->dispatch($this->event('order.paid')));
        Sleep::assertSleptTimes(1);
    }

    public function test_original_routing_headers_are_ignored_on_messages_from_a_named_exchange(): void
    {
        $delivery = Delivery::fromArray($this->event('order.paid', [
            'headers' => [Delivery::ORIGINAL_ROUTING_KEY_HEADER => 'spoofed'],
        ]));

        $this->assertSame('order.paid', $delivery->routingKey);
    }

    public function test_unhandled_events_follow_the_configured_policy(): void
    {
        $this->assertSame('ack', $this->dispatch($this->event('nobody.listens')));

        $log = Log::spy();
        $this->app['config']->set('oxide.amqp.unhandled', 'log');
        $this->assertSame('ack', $this->dispatch($this->event('nobody.listens')));

        $this->app['config']->set('oxide.amqp.unhandled', 'reject');
        $this->assertSame('reject', $this->dispatch($this->event('nobody.listens')));
        $log->shouldHaveReceived('warning')->twice();

        Event::listen('nobody.listens', static fn (): null => null);
        $this->assertSame('ack', $this->dispatch($this->event('nobody.listens')));
    }

    public function test_array_deliveries_reach_listeners_but_not_consume_handlers(): void
    {
        $seen = null;
        Event::listen('legacy.event', static function (mixed $payload, array $delivery) use (&$seen): void {
            $seen = $delivery;
        });

        $dispatcher = $this->freshDispatcher()->withArrayDeliveries();
        $this->assertSame('ack', $dispatcher->handle($this->event('legacy.event')));
        $this->assertSame('legacy.event', $seen['routing_key']);

        $dispatcher->handle($this->event('order.paid'));
        $this->assertCount(1, FlakyConsumer::$received);
    }

    public function test_published_events_get_a_message_id_and_optional_mandatory_flag(): void
    {
        Oxide::publish('a', []);
        Oxide::publish('b', [], options: ['message_id' => 'mine', 'mandatory' => true]);

        [$a, $b] = $this->fake->published();
        $this->assertMatchesRegularExpression('/^[0-9a-f-]{36}$/', $a['options']['message_id']);
        $this->assertFalse($a['options']['mandatory']);
        $this->assertSame('mine', $b['options']['message_id']);
        $this->assertTrue($b['options']['mandatory']);
    }

    /**
     * @param  array<string, mixed>  $overrides
     * @return array<string, mixed>
     */
    private function event(string $routingKey, array $overrides = []): array
    {
        return array_merge([
            'queue' => 'billing.events',
            'exchange' => 'domain.events',
            'routing_key' => $routingKey,
            'body' => '{"order_id":7}',
            'content_type' => 'application/json',
            'message_id' => 'msg-1',
            'user_id' => 'orders',
        ], $overrides);
    }

    /**
     * @param  array<string, mixed>  $delivery
     */
    private function dispatch(array $delivery): mixed
    {
        return $this->freshDispatcher()->handle($delivery);
    }

    /** The dispatcher reads its config once, when it is built. */
    private function freshDispatcher(): DeliveryDispatcher
    {
        $this->app->forgetInstance(DeliveryDispatcher::class);

        return $this->app->make(DeliveryDispatcher::class);
    }
}
