<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp\Attributes;

use Attribute;

#[Attribute(Attribute::TARGET_CLASS | Attribute::TARGET_METHOD | Attribute::IS_REPEATABLE)]
final readonly class Consume
{
    public function __construct(
        public ?string $routingKey = null,
        public ?string $type = null,
        public ?string $queue = null,
    ) {}
}
