<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp\Attributes;

use Attribute;

#[Attribute(Attribute::TARGET_CLASS | Attribute::TARGET_METHOD | Attribute::IS_REPEATABLE)]
final readonly class Consume
{
    /**
     * @param  int|null  $tries  How often to run the handler before giving up. Null uses `oxide.amqp.retry.tries`.
     * @param  int|list<int>|null  $backoff  Seconds to wait before each retry; the last value repeats. Null uses
     *                                       `oxide.amqp.retry.backoff`.
     * @param  bool  $idempotent  Run the handler in a database transaction and skip events it already processed.
     *                            Needs the `oxide-migrations` tables.
     */
    public function __construct(
        public ?string $routingKey = null,
        public ?string $type = null,
        public ?string $queue = null,
        public ?int $tries = null,
        public int|array|null $backoff = null,
        public bool $idempotent = false,
    ) {}
}
