<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Events;

use Illuminate\Support\Str;
use InvalidArgumentException;
use JsonException;
use OxidePhp\Laravel\Amqp\EventRegistry;

/**
 * The events one service publishes and consumes, as plain data that other services can check against.
 *
 * @phpstan-type Consumed array{event: string, version: int|null, queue: string|null, fields: array<string, mixed>|null}
 */
final readonly class EventContract
{
    /**
     * @param  array<string, array<int, array<string, mixed>>>  $publishes  Fields by event name and version.
     * @param  list<Consumed>  $consumes  Handlers without an event class have no version and no fields.
     */
    public function __construct(
        public string $service,
        public array $publishes,
        public array $consumes,
    ) {}

    /**
     * @param  list<string>  $published  Classes with the #[Event] attribute.
     */
    public static function fromCode(string $service, array $published, EventRegistry $registry): self
    {
        $publishes = [];
        foreach ($published as $class) {
            $event = EventSchema::event($class)
                ?? throw new InvalidArgumentException("[{$class}] in `oxide.amqp.events` has no #[Event] attribute.");
            if (isset($publishes[$event->name][$event->version])) {
                throw new InvalidArgumentException("Two classes in `oxide.amqp.events` publish version {$event->version} of [{$event->name}].");
            }
            $publishes[$event->name][$event->version] = EventSchema::describe($class, published: true);
        }
        ksort($publishes);
        foreach ($publishes as &$versions) {
            ksort($versions);
        }
        unset($versions);

        $consumes = [];
        foreach ($registry->all() as $route) {
            $consumed = [
                'event' => $route['routingKey'] ?? $route['type'] ?? '*',
                'version' => $route['event'] === null ? null : EventSchema::event($route['event'])?->version,
                'queue' => $route['queue'],
                'fields' => $route['event'] === null ? null : EventSchema::describe($route['event']),
            ];
            $consumes[serialize([$consumed['event'], $consumed['version'], $consumed['queue']])] ??= $consumed;
        }
        ksort($consumes);

        return new self($service, $publishes, array_values($consumes));
    }

    public static function fromFile(string $path): self
    {
        $json = is_file($path) ? file_get_contents($path) : false;
        if ($json === false) {
            throw new InvalidArgumentException("Cannot read the contract file [{$path}].");
        }
        try {
            $data = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException $e) {
            throw new InvalidArgumentException("[{$path}] is not valid JSON: {$e->getMessage()}", 0, $e);
        }
        if (! is_array($data) || ! is_string($data['service'] ?? null) || ! is_array($data['publishes'] ?? null) || ! is_array($data['consumes'] ?? null)) {
            throw new InvalidArgumentException("[{$path}] is not a contract file written by oxide:events:export.");
        }

        return new self($data['service'], $data['publishes'], array_values($data['consumes']));
    }

    public function toJson(): string
    {
        return json_encode([
            'service' => $this->service,
            'publishes' => (object) $this->publishes,
            'consumes' => $this->consumes,
        ], JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE)."\n";
    }

    /** Property order does not count as a difference. */
    public function equals(self $other): bool
    {
        return self::normalize([$this->service, $this->publishes, $this->consumes])
            === self::normalize([$other->service, $other->publishes, $other->consumes]);
    }

    /**
     * What changed since `$old` that existing consumers cannot read.
     *
     * @return list<string>
     */
    public function breakingChangesSince(self $old): array
    {
        $problems = [];
        foreach ($old->publishes as $name => $versions) {
            foreach ($versions as $version => $fields) {
                $now = $this->publishes[$name][$version] ?? null;
                if ($now === null) {
                    $problems[] = "{$name} v{$version} is no longer published";

                    continue;
                }
                foreach (EventSchema::problems($now, $fields) as $problem) {
                    $problems[] = "{$name} v{$version}: {$problem}";
                }
            }
        }

        return $problems;
    }

    /**
     * What this service's consumers cannot handle from `$publisher`.
     *
     * @return list<string>
     */
    public function problemsConsuming(self $publisher): array
    {
        $problems = [];
        foreach ($publisher->publishes as $name => $versions) {
            $handlers = array_filter($this->consumes, static fn (array $c): bool => Str::is($c['event'], (string) $name));
            $typed = array_filter($handlers, static fn (array $c): bool => $c['version'] !== null);
            if ($typed === []) {
                continue;
            }
            foreach ($versions as $version => $fields) {
                $subject = "{$this->service} cannot read {$name} v{$version} from {$publisher->service}";
                $matching = array_filter($typed, static fn (array $c): bool => $c['version'] === $version);
                if ($matching === [] && count($typed) === count($handlers)) {
                    $problems[] = "{$subject}: it has no handler for this version";
                }
                foreach ($matching as $handler) {
                    foreach (EventSchema::problems($fields, $handler['fields'] ?? []) as $problem) {
                        $problems[] = "{$subject}: {$problem}";
                    }
                }
            }
        }

        return array_values(array_unique($problems));
    }

    /**
     * Events this service handles by class that none of `$publishers` publishes.
     *
     * @param  list<self>  $publishers
     * @return list<string>
     */
    public function withoutPublisher(array $publishers): array
    {
        $missing = [];
        foreach ($this->consumes as $consumed) {
            $published = array_filter($publishers, static fn (self $p): bool => array_filter(
                array_keys($p->publishes),
                static fn (int|string $name): bool => Str::is($consumed['event'], (string) $name),
            ) !== []);
            if ($consumed['version'] !== null && $published === []) {
                $missing[] = $consumed['event'];
            }
        }

        return array_values(array_unique($missing));
    }

    private static function normalize(mixed $value): mixed
    {
        if (! is_array($value)) {
            return $value;
        }
        $value = array_map(self::normalize(...), $value);
        if (! array_is_list($value)) {
            ksort($value);
        }

        return $value;
    }
}
