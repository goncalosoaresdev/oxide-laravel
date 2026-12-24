<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Events\Attributes;

use Attribute;
use InvalidArgumentException;

/**
 * Marks a class as a domain event. Its public constructor-promoted properties are the payload.
 */
#[Attribute(Attribute::TARGET_CLASS)]
final readonly class Event
{
    /**
     * @param  string  $name  Routing key, for example `order.created`.
     * @param  int  $version  Raise it for a change that breaks consumers. First deploy consumers that handle both
     *                        versions, then publish the new one.
     * @param  string|null  $exchange  Null uses `oxide.amqp.default_exchange`.
     */
    public function __construct(
        public string $name,
        public int $version = 1,
        public ?string $exchange = null,
    ) {
        if ($name === '' || $version < 1) {
            throw new InvalidArgumentException('An event needs a name and a version of 1 or more.');
        }
    }
}
