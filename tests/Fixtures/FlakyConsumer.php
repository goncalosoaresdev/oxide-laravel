<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use OxidePhp\Laravel\Amqp\Attributes\Consume;
use OxidePhp\Laravel\Amqp\Delivery;
use RuntimeException;

final class FlakyConsumer
{
    /** @var list<Delivery> */
    public static array $received = [];

    #[Consume(routingKey: 'order.paid', tries: 3, backoff: [5, 30])]
    public function onPaid(Delivery $delivery): void
    {
        self::$received[] = $delivery;

        throw new RuntimeException('database is down');
    }

    #[Consume(routingKey: 'order.single')]
    public function onSingle(Delivery $delivery): void
    {
        throw new RuntimeException('no retries configured');
    }
}
