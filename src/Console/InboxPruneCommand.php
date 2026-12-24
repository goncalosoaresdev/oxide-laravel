<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use OxidePhp\Laravel\Amqp\Inbox;

final class InboxPruneCommand extends Command
{
    protected $signature = 'oxide:inbox:prune
        {--days=14 : Forget events processed more than this many days ago}';

    protected $description = 'Delete old records of processed events';

    public function handle(Inbox $inbox): int
    {
        $deleted = $inbox->prune(max(1, (int) $this->option('days')) * 86400);
        $this->info("Deleted {$deleted} record(s).");

        return self::SUCCESS;
    }
}
