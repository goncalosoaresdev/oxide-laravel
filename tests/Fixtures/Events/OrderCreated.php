<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures\Events;

use Carbon\CarbonImmutable;
use OxidePhp\Laravel\Events\Attributes\Event;

#[Event('order.created')]
final readonly class OrderCreated
{
    /**
     * @param  list<string>  $tags
     */
    public function __construct(
        public int $orderId,
        public Money $total,
        public CarbonImmutable $createdAt,
        public ?string $note = null,
        public float $discount = 0.0,
        public array $tags = [],
    ) {}
}
