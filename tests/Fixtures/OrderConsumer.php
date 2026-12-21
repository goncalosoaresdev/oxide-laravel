<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use OxidePhp\Laravel\Amqp\Attributes\Consume;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;

final class OrderConsumer
{
    /** @var list<array{method: string, payload: mixed, queue: string}> */
    public static array $received = [];

    #[Consume(routingKey: 'order.created')]
    public function onOrderCreated(Delivery $delivery, mixed $payload): Disposition
    {
        self::$received[] = [
            'method' => 'onOrderCreated',
            'payload' => $payload,
            'queue' => $delivery->queue,
        ];

        return Disposition::Ack;
    }

    #[Consume(routingKey: 'order.failed', queue: 'orders.events')]
    public function onOrderFailed(Delivery $delivery, mixed $payload): Disposition
    {
        self::$received[] = [
            'method' => 'onOrderFailed',
            'payload' => $payload,
            'queue' => $delivery->queue,
        ];

        return Disposition::Nack;
    }

    public static function reset(): void
    {
        self::$received = [];
    }
}
