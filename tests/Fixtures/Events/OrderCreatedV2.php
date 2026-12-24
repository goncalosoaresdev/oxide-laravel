<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures\Events;

use OxidePhp\Laravel\Events\Attributes\Event;

#[Event('order.created', version: 2, exchange: 'orders')]
final readonly class OrderCreatedV2
{
    public function __construct(public string $orderUuid) {}
}
