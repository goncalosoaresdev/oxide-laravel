<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use Closure;
use DateTimeInterface;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;

/**
 * Runs whatever the test puts in `$callback`.
 */
final class CallbackJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;

    /** @var (Closure(self): mixed)|null */
    public static ?Closure $callback = null;

    public static ?string $tenant = null;

    public function __construct(
        public ?int $tries = null,
        public ?int $maxExceptions = null,
        private readonly ?int $retryForSeconds = null,
    ) {}

    public function retryUntil(): ?DateTimeInterface
    {
        return $this->retryForSeconds === null ? null : now()->addSeconds($this->retryForSeconds);
    }

    public function handle(): void
    {
        if (self::$callback !== null) {
            (self::$callback)($this);
        }
    }

    public static function currentTenant(): ?string
    {
        return once(static fn (): ?string => self::$tenant);
    }
}
