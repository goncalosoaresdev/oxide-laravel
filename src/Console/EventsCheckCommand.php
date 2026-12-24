<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Events\EventContract;

final class EventsCheckCommand extends Command
{
    use LoadsContracts;

    protected $signature = 'oxide:events:check
        {--path= : The contract file (default: oxide-events.json)}
        {--with=* : Contract files of other services, or directories with them}';

    protected $description = 'Fail when the events in the code break consumers or differ from the contract file';

    public function handle(EventRegistry $registry): int
    {
        $own = $this->contractFromCode($registry);
        $committed = EventContract::fromFile($this->contractPath());
        $others = $this->otherContracts($own);

        $problems = $own->breakingChangesSince($committed);
        if ($problems === [] && ! $own->equals($committed)) {
            $problems[] = 'The contract file is out of date. Run `php artisan oxide:events:export` and commit it.';
        }
        array_push($problems, ...$own->problemsConsuming($own));
        foreach ($others as $other) {
            array_push($problems, ...$own->problemsConsuming($other), ...$other->problemsConsuming($own));
        }

        if ($others !== []) {
            foreach ($own->withoutPublisher([$own, ...$others]) as $event) {
                $this->warn("No given service publishes [{$event}].");
            }
        }
        foreach ($problems as $problem) {
            $this->error($problem);
        }
        if ($problems !== []) {
            return self::FAILURE;
        }
        $this->info('Events are compatible.');

        return self::SUCCESS;
    }
}
