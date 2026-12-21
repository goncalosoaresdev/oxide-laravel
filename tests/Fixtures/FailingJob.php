<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use RuntimeException;
use Throwable;

final class FailingJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    public int $tries = 3;

    /** @var list<int> */
    public array $backoff = [10, 30];

    /** @var list<string> */
    public static array $failedReasons = [];

    public function __construct(public readonly string $reason = 'boom') {}

    public function handle(): void
    {
        throw new RuntimeException($this->reason);
    }

    public function failed(Throwable $e): void
    {
        self::$failedReasons[] = $e->getMessage();
    }

    public static function reset(): void
    {
        self::$failedReasons = [];
    }
}
