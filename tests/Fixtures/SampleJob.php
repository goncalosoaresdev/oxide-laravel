<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Facades\Context;

final class SampleJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    /** @var list<array{value: string, request_id: mixed, traceparent: mixed}> */
    public static array $handled = [];

    public function __construct(public readonly string $value) {}

    public function handle(): void
    {
        self::$handled[] = [
            'value' => $this->value,
            'request_id' => Context::get('request_id'),
            'traceparent' => Context::get('traceparent'),
        ];
    }

    public static function reset(): void
    {
        self::$handled = [];
    }
}
