<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Events;

use BackedEnum;
use Carbon\CarbonImmutable;
use DateTimeInterface;
use InvalidArgumentException;
use OxidePhp\Laravel\Events\Attributes\Event;
use ReflectionClass;
use ReflectionEnum;
use ReflectionNamedType;
use ReflectionParameter;
use ReflectionProperty;
use ReflectionType;
use ReflectionUnionType;
use Throwable;

/**
 * Turns event classes into JSON payloads and back, and describes and compares their shape.
 *
 * A schema is plain data, so it can be stored in a contract file:
 *   ['order_id' => ['type' => 'int'], 'note' => ['type' => 'string', 'nullable' => true, 'optional' => true]]
 *
 * @phpstan-type Field array{type: string, nullable?: bool, optional?: bool, values?: list<int|string>, fields?: array<string, mixed>}
 */
final class EventSchema
{
    public static function event(string $class): ?Event
    {
        if (! class_exists($class)) {
            return null;
        }
        $attribute = (new ReflectionClass($class))->getAttributes(Event::class)[0] ?? null;

        return $attribute?->newInstance();
    }

    /**
     * @return array<string, mixed>
     */
    public static function toPayload(object $event): array
    {
        $payload = [];
        foreach (self::parameters($event::class) as $parameter) {
            $payload[$parameter->getName()] = self::encode($event->{$parameter->getName()});
        }

        return $payload;
    }

    /**
     * @template T of object
     *
     * @param  class-string<T>  $class
     * @return T
     *
     * @throws InvalidEventException
     */
    public static function fromPayload(string $class, mixed $payload): object
    {
        if (! is_array($payload)) {
            throw new InvalidEventException("Payload of [{$class}] is not a JSON object.");
        }

        $arguments = [];
        foreach (self::parameters($class) as $parameter) {
            $name = $parameter->getName();
            if (array_key_exists($name, $payload)) {
                $arguments[$name] = self::decode($parameter->getType(), $payload[$name], "{$class}::\${$name}");
            } elseif (! $parameter->isDefaultValueAvailable()) {
                throw new InvalidEventException("[{$class}::\${$name}] is missing from the payload.");
            }
        }

        try {
            return new $class(...$arguments);
        } catch (Throwable $e) {
            // Also a constructor that validates: the same payload fails every time.
            throw new InvalidEventException("[{$class}] ".$e->getMessage(), 0, $e);
        }
    }

    /**
     * @param  bool  $published  Describe what is sent, which always includes the properties that have a default.
     * @param  list<string>  $parents
     * @return array<string, Field>
     */
    public static function describe(string $class, bool $published = false, array $parents = []): array
    {
        $fields = [];
        foreach (self::parameters($class) as $parameter) {
            $fields[$parameter->getName()] = self::describeType($parameter->getType(), $published, [...$parents, $class])
                + (! $published && $parameter->isDefaultValueAvailable() ? ['optional' => true] : []);
        }

        return $fields;
    }

    /**
     * What stops a consumer that expects `$expected` from reading events shaped like `$published`.
     *
     * @param  array<string, mixed>  $published
     * @param  array<string, mixed>  $expected
     * @return list<string>
     */
    public static function problems(array $published, array $expected, string $path = ''): array
    {
        $problems = [];
        foreach ($expected as $name => $want) {
            $field = $path.$name;
            $have = $published[$name] ?? null;
            if ($have === null) {
                if (! ($want['optional'] ?? false)) {
                    $problems[] = "{$field} is missing";
                }

                continue;
            }
            if (($have['nullable'] ?? false) && ! ($want['nullable'] ?? false)) {
                $problems[] = "{$field} can be null";
            }
            if ($want['type'] === 'mixed') {
                continue;
            }
            $accepted = explode('|', $want['type']);
            if (in_array('float', $accepted, true)) {
                $accepted[] = 'int';
            }
            if (array_diff(explode('|', $have['type']), $accepted) !== []) {
                $problems[] = "{$field} is {$have['type']}, not {$want['type']}";

                continue;
            }
            if (isset($want['values'])) {
                // Without a list of its own, the publisher can send any value.
                $extra = isset($have['values']) ? array_diff($have['values'], $want['values']) : ['any value'];
                if ($extra !== []) {
                    $problems[] = "{$field} can be ".implode(', ', $extra);
                }
            }
            if (isset($want['fields'], $have['fields'])) {
                array_push($problems, ...self::problems($have['fields'], $want['fields'], $field.'.'));
            }
        }

        return $problems;
    }

    /**
     * @return list<ReflectionParameter>
     */
    private static function parameters(string $class): array
    {
        if (! class_exists($class) || enum_exists($class)) {
            throw new InvalidArgumentException("Events cannot carry [{$class}]. Use a class, a backed enum or a date.");
        }
        $parameters = (new ReflectionClass($class))->getConstructor()?->getParameters() ?? [];
        foreach ($parameters as $parameter) {
            $property = $parameter->isPromoted() ? new ReflectionProperty($class, $parameter->getName()) : null;
            if ($property === null || ! $property->isPublic()) {
                throw new InvalidArgumentException("[{$class}::\${$parameter->getName()}] must be a public promoted property to be part of an event.");
            }
        }

        return $parameters;
    }

    private static function encode(mixed $value): mixed
    {
        return match (true) {
            is_array($value) => array_map(self::encode(...), $value),
            $value instanceof BackedEnum => $value->value,
            // Microseconds and offset survive the trip.
            $value instanceof DateTimeInterface => $value->format('Y-m-d\TH:i:s.uP'),
            is_object($value) => self::toPayload($value),
            default => $value,
        };
    }

    private static function decode(?ReflectionType $type, mixed $value, string $field): mixed
    {
        if ($value === null && ($type === null || $type->allowsNull())) {
            return null;
        }
        if (! $type instanceof ReflectionNamedType) {
            return $value;
        }

        $name = $type->getName();
        $ok = match ($name) {
            'int' => is_int($value),
            'float' => is_int($value) || is_float($value),
            'string' => is_string($value),
            'bool' => is_bool($value),
            'array' => is_array($value),
            'mixed' => true,
            default => null,
        };
        if ($ok !== null) {
            return $ok ? $value : throw new InvalidEventException("[{$field}] must be {$name}, got ".get_debug_type($value).'.');
        }

        try {
            if (is_a($name, BackedEnum::class, true)) {
                return $name::from($value);
            }
            if (is_a($name, DateTimeInterface::class, true)) {
                if (! is_string($value)) {
                    throw new InvalidEventException("[{$field}] must be a date.");
                }

                return interface_exists($name) ? new CarbonImmutable($value) : new $name($value);
            }
        } catch (InvalidEventException $e) {
            throw $e;
        } catch (Throwable $e) {
            throw new InvalidEventException("[{$field}] ".$e->getMessage(), 0, $e);
        }

        return class_exists($name)
            ? self::fromPayload($name, $value)
            : throw new InvalidEventException("[{$field}] has a type that events cannot carry: {$name}.");
    }

    /**
     * @param  list<string>  $parents
     * @return Field
     */
    private static function describeType(?ReflectionType $type, bool $published, array $parents): array
    {
        $nullable = $type !== null && $type->allowsNull() ? ['nullable' => true] : [];
        if ($type instanceof ReflectionUnionType) {
            $names = array_filter(array_map(strval(...), $type->getTypes()), static fn (string $n): bool => $n !== 'null');
            foreach ($names as $name) {
                if (class_exists($name) || interface_exists($name)) {
                    throw new InvalidArgumentException("An event property cannot be a union with a class: {$type}.");
                }
            }
            sort($names);

            return ['type' => implode('|', $names)] + $nullable;
        }
        if (! $type instanceof ReflectionNamedType || $type->getName() === 'mixed') {
            return ['type' => 'mixed', 'nullable' => true];
        }

        $name = $type->getName();
        if (is_a($name, BackedEnum::class, true)) {
            $values = array_map(static fn (BackedEnum $case): int|string => $case->value, $name::cases());
            sort($values);

            return ['type' => (string) (new ReflectionEnum($name))->getBackingType(), 'values' => $values] + $nullable;
        }
        if (is_a($name, DateTimeInterface::class, true)) {
            return ['type' => 'datetime'] + $nullable;
        }
        if (! $type->isBuiltin()) {
            // A class that contains itself is described once.
            return ['type' => 'object']
                + (in_array($name, $parents, true) ? [] : ['fields' => self::describe($name, $published, $parents)])
                + $nullable;
        }

        return ['type' => $name] + $nullable;
    }
}
