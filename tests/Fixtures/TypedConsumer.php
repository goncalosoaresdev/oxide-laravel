<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use OxidePhp\Laravel\Amqp\Attributes\Consume;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Tests\Fixtures\Events\OrderCreated;
use OxidePhp\Laravel\Tests\Fixtures\Events\OrderCreatedV2;

final class TypedConsumer
{
    /** @var list<array{object, Delivery|null}> */
    public static array $received = [];

    #[Consume(tries: 3, backoff: 5)]
    public function created(OrderCreated $event, Delivery $delivery): void
    {
        self::$received[] = [$event, $delivery];
    }

    #[Consume]
    public function createdV2(OrderCreatedV2 $event): void
    {
        self::$received[] = [$event, null];
    }
}
