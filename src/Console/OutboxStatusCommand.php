<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use OxidePhp\Laravel\Amqp\Outbox;

final class OutboxStatusCommand extends Command
{
    protected $signature = 'oxide:outbox:status
        {--max-age= : Fail when the oldest event has waited longer than this many seconds}';

    protected $description = 'Show how many events are waiting in the outbox';

    public function handle(Outbox $outbox): int
    {
        $status = $outbox->status();
        $this->line("{$status['waiting']} event(s) waiting, the oldest for {$status['oldest_seconds']} s.");
        if ($status['last_error'] !== null) {
            $this->line("Last error: {$status['last_error']}");
        }

        $maxAge = $this->option('max-age');

        return $maxAge !== null && $status['oldest_seconds'] > (int) $maxAge ? self::FAILURE : self::SUCCESS;
    }
}
