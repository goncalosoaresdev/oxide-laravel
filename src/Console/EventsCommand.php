<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Closure;
use Illuminate\Console\Command;
use Illuminate\Support\Str;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Events\EventContract;
use OxidePhp\Laravel\Events\EventSchema;

final class EventsCommand extends Command
{
    use LoadsContracts;

    protected $signature = 'oxide:events
        {--with=* : Contract files of other services, or directories with them}
        {--mermaid : Print a Mermaid diagram of who sends what to whom}';

    protected $description = 'Show the events this service publishes and handles';

    public function handle(EventRegistry $registry): int
    {
        $own = $this->contractFromCode($registry);
        $contracts = [$own, ...$this->otherContracts($own)];

        if ($this->option('mermaid')) {
            $this->line($this->mermaid($contracts));

            return self::SUCCESS;
        }

        $rows = [];
        foreach ($contracts as $contract) {
            foreach ($contract->publishes as $name => $versions) {
                foreach (array_keys($versions) as $version) {
                    $consumers = array_filter($contracts, fn (EventContract $c): bool => $this->consumes($c, (string) $name));
                    $rows[] = [$contract->service, $name, "v{$version}", implode(', ', array_map(static fn (EventContract $c): string => $c->service, $consumers))];
                }
            }
        }
        $this->table(['Published by', 'Event', 'Version', 'Known consumers'], $rows);

        $config = $this->laravel->make('config');
        $rows = [];
        foreach ($registry->all() as $route) {
            $event = $route['event'] === null ? null : EventSchema::event($route['event']);
            $rows[] = [
                $route['routingKey'] ?? $route['type'] ?? '*',
                $event === null ? 'any' : "v{$event->version}",
                match (true) {
                    is_string($route['handler']) => $route['handler'],
                    $route['handler'] instanceof Closure => 'Closure',
                    default => get_debug_type($route['handler']),
                },
                $route['queue'] ?? 'any',
                $route['tries'] ?? $config->get('oxide.amqp.retry.tries', 1),
                $route['idempotent'] ? 'yes' : 'no',
            ];
        }
        $this->table(['Handled event', 'Version', 'Handler', 'Queue', 'Tries', 'Idempotent'], $rows);

        return self::SUCCESS;
    }

    private function consumes(EventContract $contract, string $name): bool
    {
        foreach ($contract->consumes as $consumed) {
            if (Str::is($consumed['event'], $name)) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param  list<EventContract>  $contracts
     */
    private function mermaid(array $contracts): string
    {
        $label = static fn (string $text): string => '"'.str_replace('"', '#quot;', $text).'"';
        $lines = ['flowchart LR'];
        foreach ($contracts as $i => $contract) {
            $lines[] = "    s{$i}[{$label($contract->service)}]";
        }
        $e = 0;
        foreach ($contracts as $i => $publisher) {
            foreach ($publisher->publishes as $name => $versions) {
                $versionList = implode(', ', array_map(static fn (int|string $v): string => "v{$v}", array_keys($versions)));
                $lines[] = "    e{$e}([{$label("{$name} {$versionList}")}])";
                $lines[] = "    s{$i} --> e{$e}";
                foreach ($contracts as $j => $consumer) {
                    if ($this->consumes($consumer, (string) $name)) {
                        $lines[] = "    e{$e} --> s{$j}";
                    }
                }
                $e++;
            }
        }

        return implode("\n", $lines);
    }
}
