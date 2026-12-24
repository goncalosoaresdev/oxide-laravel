<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures\Events;

enum Currency: string
{
    case Eur = 'EUR';
    case Usd = 'USD';
}
