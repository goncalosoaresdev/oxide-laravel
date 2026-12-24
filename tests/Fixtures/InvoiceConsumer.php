<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use Illuminate\Support\Facades\DB;
use OxidePhp\Laravel\Amqp\Attributes\Consume;
use OxidePhp\Laravel\Amqp\Delivery;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Facades\Oxide;
use RuntimeException;

final class InvoiceConsumer
{
    public static bool $fail = false;

    public static ?Disposition $result = null;

    #[Consume('order.created', tries: 3, backoff: 5, idempotent: true)]
    public function create(Delivery $delivery): ?Disposition
    {
        DB::table('invoices')->insert(['name' => 'invoice']);
        Oxide::publish('invoice.created', []);
        if (self::$fail) {
            throw new RuntimeException('failed after writing');
        }

        return self::$result;
    }
}
