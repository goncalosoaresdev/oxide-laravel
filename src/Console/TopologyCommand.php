<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Closure;
use Illuminate\Console\Command;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Amqp\ManagementApi;
use OxidePhp\Laravel\Events\EventSchema;

/**
 * Creates what the registered handlers need in RabbitMQ. It never changes or deletes what is there.
 */
final class TopologyCommand extends Command
{
    protected $signature = 'oxide:topology
        {--queue= : Queue for handlers that do not name one (default: OXIDE_AMQP_QUEUE)}
        {--exchange= : Exchange for events that do not name one (default: OXIDE_AMQP_EXCHANGE)}
        {--type=quorum : Type of new queues: quorum or classic}
        {--apply : Create what is missing; without it, only show it}';

    protected $description = 'Create the RabbitMQ queues, dead-letter queues and bindings that the event handlers need';

    /** @var array<string, Closure(): void> */
    private array $missing = [];

    public function handle(EventRegistry $registry, ManagementApi $api): int
    {
        $type = $this->option('type');
        if (! is_string($type) || ! in_array($type, ['quorum', 'classic'], true)) {
            $this->error('--type must be quorum or classic.');

            return self::FAILURE;
        }

        $this->missing = [];
        $wanted = $this->wantedBindings($registry);
        if ($wanted === null) {
            return self::FAILURE;
        }

        $exchanges = array_unique(array_merge([], ...array_map(array_keys(...), array_values($wanted))));
        foreach ($exchanges as $exchange) {
            $this->planExchange($api, (string) $exchange, $wanted);
        }
        foreach ($wanted as $queue => $bindings) {
            $exists = $this->planQueue($api, (string) $queue, $type);
            $this->planBindings($api, (string) $queue, $bindings, $exists);
        }

        if ($this->missing === []) {
            $this->info('Nothing to create.');

            return self::SUCCESS;
        }
        foreach ($this->missing as $description => $create) {
            if ($this->option('apply')) {
                $create();
            }
            $this->line(($this->option('apply') ? 'Created ' : 'Missing ').$description);
        }
        if (! $this->option('apply')) {
            $this->info('Run again with --apply to create these.');
        }

        return self::SUCCESS;
    }

    /**
     * Routing keys by queue and exchange, or null when a handler's queue is not known.
     *
     * @return array<string, array<string, list<string>>>|null
     */
    private function wantedBindings(EventRegistry $registry): ?array
    {
        $config = $this->laravel->make('config');
        $defaultExchange = (string) ($this->option('exchange') ?? $config->get('oxide.amqp.default_exchange', 'domain.events'));
        $defaultQueues = array_values(array_filter(array_map(trim(...), explode(',', (string) ($this->option('queue') ?? $config->get('oxide.queue.default'))))));

        $wanted = [];
        foreach ($registry->all() as $route) {
            $pattern = $route['routingKey'];
            $name = $pattern ?? $route['type'] ?? '*';

            $queue = $route['queue'];
            if ($queue === null) {
                if (count($defaultQueues) !== 1) {
                    $this->error("Cannot tell which queue the handler of [{$name}] reads. Use --queue, or name it in #[Consume].");

                    return null;
                }
                $queue = $defaultQueues[0];
            }
            if (str_contains($queue, '*')) {
                $this->warn("Skipped [{$name}]: its queue [{$queue}] is a pattern.");

                continue;
            }

            $wanted[$queue] ??= [];
            if ($pattern === null) {
                if ($route['type'] !== null) {
                    $this->warn("Bind [{$queue}] yourself for type [{$route['type']}]: RabbitMQ routes by routing key only.");
                }

                continue;
            }

            $key = self::bindingKey($pattern);
            if ($key === null) {
                $this->warn("Bind [{$queue}] yourself for [{$pattern}]: RabbitMQ only has wildcards for whole words between dots.");

                continue;
            }
            $exchange = ($route['event'] === null ? null : EventSchema::event($route['event'])?->exchange) ?? $defaultExchange;
            if ($exchange === '') {
                $this->warn("Skipped the binding for [{$pattern}]: the default exchange takes none.");

                continue;
            }
            $wanted[$queue][$exchange][] = $key;
        }

        return array_map(
            static fn (array $exchanges): array => array_map(static fn (array $keys): array => array_values(array_unique($keys)), $exchanges),
            $wanted,
        );
    }

    /** Handlers match `*` against any text, dots included. For whole words that is RabbitMQ's `#`. */
    private static function bindingKey(string $pattern): ?string
    {
        $words = explode('.', $pattern);
        foreach ($words as $i => $word) {
            if ($word === '*') {
                $words[$i] = '#';
            } elseif (str_contains($word, '*') || $word === '#') {
                return null;
            }
        }

        return implode('.', $words);
    }

    /**
     * @param  array<string, array<string, list<string>>>  $wanted
     */
    private function planExchange(ManagementApi $api, string $exchange, array $wanted): void
    {
        $found = $api->findExchange($exchange);
        if ($found === null) {
            $this->missing["topic exchange [{$exchange}]"] = static fn () => $api->createExchange($exchange, 'topic');

            return;
        }

        $keys = array_merge([], ...array_map(static fn (array $bindings): array => $bindings[$exchange] ?? [], array_values($wanted)));
        $wildcards = array_filter($keys, static fn (string $key): bool => str_contains($key, '#'));
        if (($found['type'] ?? '') === 'direct' && $wildcards !== []) {
            $this->warn("Exchange [{$exchange}] is a direct exchange, so these wildcards match nothing: ".implode(', ', $wildcards));
        }
    }

    /** Returns whether the queue exists. */
    private function planQueue(ManagementApi $api, string $queue, string $type): bool
    {
        $dlq = "{$queue}.dlq";
        $found = $api->findQueue($queue);

        if ($found === null) {
            $this->missing["{$type} queue [{$queue}], dead-lettering to [{$dlq}]"] = static fn () => $api->createQueue($queue, [
                'x-queue-type' => $type,
                'x-dead-letter-exchange' => '',
                'x-dead-letter-routing-key' => $dlq,
            ]);
            if (filter_var(getenv('OXIDE_AMQP_DECLARE_QUEUE'), FILTER_VALIDATE_BOOL)) {
                $this->warn('Set OXIDE_AMQP_DECLARE_QUEUE=false: RabbitMQ refuses to declare the same queue with other arguments.');
            }
        } elseif (isset($found['arguments']['x-dead-letter-exchange']) || isset($found['effective_policy_definition']['dead-letter-exchange'])) {
            return true;
        } else {
            $policy = json_encode(['dead-letter-exchange' => '', 'dead-letter-routing-key' => $dlq], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
            $this->warn("Queue [{$queue}] has no dead-letter exchange, so RabbitMQ deletes the events that fail. A queue cannot be changed, but a policy can add one:");
            $this->line(sprintf(
                '  rabbitmqctl set_policy -p %s %s %s %s --apply-to queues',
                escapeshellarg($api->vhost),
                escapeshellarg("{$queue}-dlq"),
                escapeshellarg('^'.preg_quote($queue).'$'),
                escapeshellarg($policy),
            ));
            if (($found['policy'] ?? '') !== '') {
                $this->line("  Only one policy applies to a queue: add these settings to [{$found['policy']}] instead.");
            }
        }

        if ($api->findQueue($dlq) === null) {
            // First, so nothing can be dead-lettered before it exists.
            $this->missing = ["{$type} queue [{$dlq}]" => static fn () => $api->createQueue($dlq, ['x-queue-type' => $type])] + $this->missing;
        }

        return $found !== null;
    }

    /**
     * @param  array<string, list<string>>  $wanted
     */
    private function planBindings(ManagementApi $api, string $queue, array $wanted, bool $exists): void
    {
        $existing = [];
        foreach ($exists ? $api->bindings($queue) : [] as $binding) {
            $existing[(string) ($binding['source'] ?? '')][] = (string) ($binding['routing_key'] ?? '');
        }

        foreach ($wanted as $exchange => $keys) {
            foreach (array_diff($keys, $existing[$exchange] ?? []) as $key) {
                $this->missing["binding [{$exchange}] -- {$key} --> [{$queue}]"] = static fn () => $api->bind($queue, $exchange, $key);
            }
            foreach (array_diff($existing[$exchange] ?? [], $keys) as $key) {
                $this->warn("Binding [{$exchange}] -- {$key} --> [{$queue}] has no handler. Remove it if nothing else needs it.");
            }
        }
    }
}
