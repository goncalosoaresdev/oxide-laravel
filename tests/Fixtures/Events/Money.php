<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures\Events;

final readonly class Money
{
    public function __construct(public int $cents, public Currency $currency) {}
}
