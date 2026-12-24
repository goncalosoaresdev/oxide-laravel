<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Events\EventContract;

final class EventsExportCommand extends Command
{
    use LoadsContracts;

    protected $signature = 'oxide:events:export
        {--path= : The contract file (default: oxide-events.json)}
        {--force : Write it even when consumers would break}';

    protected $description = 'Write the events this service publishes and consumes to its contract file';

    public function handle(EventRegistry $registry): int
    {
        $path = $this->contractPath();
        $contract = $this->contractFromCode($registry);

        $breaking = is_file($path) ? $contract->breakingChangesSince(EventContract::fromFile($path)) : [];
        foreach ($breaking as $change) {
            $this->warn($change);
        }
        if ($breaking !== [] && ! $this->option('force')) {
            $this->error('These changes break consumers. Publish a new event version, or use --force when no consumer needs the old one.');

            return self::FAILURE;
        }

        if (file_put_contents($path, $contract->toJson()) === false) {
            $this->error("Cannot write [{$path}].");

            return self::FAILURE;
        }
        $this->info("Wrote {$path}. Commit it.");

        return self::SUCCESS;
    }
}
