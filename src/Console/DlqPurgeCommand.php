<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use OxidePhp\Laravel\Amqp\ManagementApi;

final class DlqPurgeCommand extends Command
{
    protected $signature = 'oxide:dlq:purge
        {queue : The dead-letter queue}
        {--force : Do not ask for confirmation}';

    protected $description = 'Delete every message in a RabbitMQ dead-letter queue';

    public function handle(ManagementApi $api): int
    {
        $queue = (string) $this->input->getArgument('queue');
        $count = (int) ($api->queue($queue)['messages'] ?? 0);

        if (! $this->option('force') && ! $this->confirm("Permanently delete about {$count} message(s) from [{$queue}]?")) {
            $this->line('Nothing was deleted.');

            return self::FAILURE;
        }

        $api->purge($queue);
        $this->info("Purged [{$queue}].");

        return self::SUCCESS;
    }
}
