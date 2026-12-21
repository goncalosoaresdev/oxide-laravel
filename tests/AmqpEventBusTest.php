<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Tests\Fixtures\OrderConsumer;

final class AmqpEventBusTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        OrderConsumer::reset();
    }

    public function test_oxide_facade_publishes_json_events_with_metadata_and_fake_assertions(): void
    {
        $fake = Oxide::fake();
        $fake->assertNothingPublished();

        Oxide::publish('order.created', ['order_id' => 99, 'amount' => 1500]);

        $fake->assertPublished(
            'order.created',
            static fn (array $msg): bool => is_array($msg['decoded']) && $msg['decoded']['order_id'] === 99,
            exchange: 'domain.events',
        );
        $fake->assertPublishedTimes('order.created', 1);

        $published = $fake->published('order.created')[0];
        $this->assertSame('application/json', $published['options']['content_type']);
        $this->assertSame('billing-service', $published['options']['app_id']);
        $this->assertTrue($published['options']['confirm']);
    }

    public function test_fake_transport_can_simulate_publish_failures(): void
    {
        $fake = Oxide::fake();
        $fake->shouldFailWith('broker nacked confirm');

        $this->expectException(AmqpPublishException::class);
        $this->expectExceptionMessage('broker nacked confirm');

        Oxide::publish('order.created', ['order_id' => 1]);
    }

    public function test_consume_attribute_routing_and_dispositions(): void
    {
        /** @var EventRegistry $registry */
        $registry = $this->app->make(EventRegistry::class);
        $registry->registerConsumer(OrderConsumer::class);

        /** @var DeliveryDispatcher $dispatcher */
        $dispatcher = $this->app->make(DeliveryDispatcher::class);

        $ackResult = $dispatcher->handle([
            'queue' => 'orders.events',
            'routing_key' => 'order.created',
            'body' => json_encode(['order_id' => 77], JSON_THROW_ON_ERROR),
            'content_type' => 'application/json',
        ]);

        $this->assertSame('ack', $ackResult);
        $this->assertCount(1, OrderConsumer::$received);
        $this->assertSame('onOrderCreated', OrderConsumer::$received[0]['method']);
        $this->assertSame(['order_id' => 77], OrderConsumer::$received[0]['payload']);

        $nackResult = $dispatcher->handle([
            'queue' => 'orders.events',
            'routing_key' => 'order.failed',
            'body' => json_encode(['order_id' => 78], JSON_THROW_ON_ERROR),
            'content_type' => 'application/json',
        ]);

        $this->assertSame('nack', $nackResult);
        $this->assertCount(2, OrderConsumer::$received);
        $this->assertSame('onOrderFailed', OrderConsumer::$received[1]['method']);
    }

    public function test_wildcard_handler_routes_matching_events(): void
    {
        $captured = [];

        /** @var EventRegistry $registry */
        $registry = $this->app->make(EventRegistry::class);
        $registry->on('billing.*', static function (Delivery $delivery, mixed $payload) use (&$captured): Disposition {
            $captured[] = [$delivery->routingKey, $payload];

            return Disposition::Requeue;
        });

        /** @var DeliveryDispatcher $dispatcher */
        $dispatcher = $this->app->make(DeliveryDispatcher::class);
        $result = $dispatcher->handle([
            'queue' => 'billing.events',
            'routing_key' => 'billing.invoice.paid',
            'body' => '{"invoice_id":5}',
            'content_type' => 'application/json',
        ]);

        $this->assertSame('requeue', $result);
        $this->assertSame([['billing.invoice.paid', ['invoice_id' => 5]]], $captured);
    }
}
