<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Illuminate\Support\Str;
use OxidePhp\Laravel\Amqp\Attributes\Consume;
use OxidePhp\Laravel\Events\EventSchema;
use ReflectionClass;
use ReflectionMethod;
use ReflectionNamedType;

/**
 * Maps incoming AMQP deliveries (by type, routing key, or queue pattern)
 * to container-resolved handler callables.
 *
 * `event` is the #[Event] class the handler takes as a parameter, if any.
 *
 * @phpstan-type Route array{routingKey: ?string, type: ?string, queue: ?string, handler: callable|string, tries: ?int, backoff: int|list<int>|null, idempotent: bool, event: ?class-string}
 */
final class EventRegistry
{
    /**
     * @var list<Route>
     */
    private array $routes = [];

    /**
     * Register a handler for a routing key / event type pattern (supports `*` wildcards).
     *
     * @param  int|list<int>|null  $backoff
     */
    public function on(
        string $pattern,
        callable|string $handler,
        ?string $queue = null,
        ?int $tries = null,
        int|array|null $backoff = null,
        bool $idempotent = false,
    ): self
    {
        return $this->addRoute($pattern, $pattern, $queue, $handler, $tries, $backoff, $idempotent);
    }

    /**
     * Register an explicit route matching specific delivery fields.
     *
     * @param  int|list<int>|null  $backoff
     */
    public function addRoute(
        ?string $routingKey,
        ?string $type,
        ?string $queue,
        callable|string $handler,
        ?int $tries = null,
        int|array|null $backoff = null,
        bool $idempotent = false,
    ): self
    {
        $event = self::eventClass($handler);
        if ($event !== null && $routingKey === null && $type === null) {
            $routingKey = $type = EventSchema::event($event)?->name;
        }

        $this->routes[] = [
            'routingKey' => $routingKey,
            'type' => $type,
            'queue' => $queue,
            'handler' => $handler,
            'tries' => $tries,
            'backoff' => $backoff,
            'idempotent' => $idempotent,
            'event' => $event,
        ];

        return $this;
    }

    /**
     * Inspect a consumer class for #[Consume] attributes on the class or its public methods.
     *
     * @param  class-string  $consumerClass
     */
    public function registerConsumer(string $consumerClass): self
    {
        $reflection = new ReflectionClass($consumerClass);

        foreach ($reflection->getAttributes(Consume::class) as $attribute) {
            /** @var Consume $meta */
            $meta = $attribute->newInstance();
            $this->addRoute(
                routingKey: $meta->routingKey,
                type: $meta->type,
                queue: $meta->queue,
                handler: $consumerClass,
                tries: $meta->tries,
                backoff: $meta->backoff,
                idempotent: $meta->idempotent,
            );
        }

        foreach ($reflection->getMethods(ReflectionMethod::IS_PUBLIC) as $method) {
            foreach ($method->getAttributes(Consume::class) as $attribute) {
                /** @var Consume $meta */
                $meta = $attribute->newInstance();
                $this->addRoute(
                    routingKey: $meta->routingKey,
                    type: $meta->type,
                    queue: $meta->queue,
                    handler: sprintf('%s@%s', $consumerClass, $method->getName()),
                    tries: $meta->tries,
                    backoff: $meta->backoff,
                    idempotent: $meta->idempotent,
                );
            }
        }

        return $this;
    }

    /**
     * Find the first handler matching the incoming delivery, or null if none registered.
     */
    public function match(Delivery $delivery): callable|string|null
    {
        return $this->matchRoute($delivery)['handler'] ?? null;
    }

    /**
     * Like match(), but returns the whole route including its retry settings.
     *
     * @return Route|null
     */
    public function matchRoute(Delivery $delivery): ?array
    {
        foreach ($this->routes as $route) {
            if ($this->matchesRoute($delivery, $route) && $this->matchesVersion($delivery, $route)) {
                return $route;
            }
        }

        return null;
    }

    /**
     * Find a handler that wants this event, but in another version.
     *
     * @return Route|null
     */
    public function matchOtherVersion(Delivery $delivery): ?array
    {
        foreach ($this->routes as $route) {
            if ($this->matchesRoute($delivery, $route) && ! $this->matchesVersion($delivery, $route)) {
                return $route;
            }
        }

        return null;
    }

    /**
     * @return list<Route>
     */
    public function all(): array
    {
        return $this->routes;
    }

    /**
     * @param  Route  $route
     */
    private function matchesVersion(Delivery $delivery, array $route): bool
    {
        return $route['event'] === null
            || EventSchema::event($route['event'])?->version === $delivery->eventVersion();
    }

    /**
     * @return class-string|null
     */
    private static function eventClass(callable|string $handler): ?string
    {
        foreach (HandlerParameters::of($handler) as $parameter) {
            $type = $parameter->getType();
            if ($type instanceof ReflectionNamedType && EventSchema::event($type->getName()) !== null) {
                /** @var class-string */
                return $type->getName();
            }
        }

        return null;
    }

    /**
     * @param  Route  $route
     */
    private function matchesRoute(Delivery $delivery, array $route): bool
    {
        if ($route['queue'] !== null && ! Str::is($route['queue'], $delivery->queue)) {
            return false;
        }

        // When registered via on($pattern), routingKey and type hold the same pattern:
        // match if EITHER delivery.type OR delivery.routingKey matches.
        if (
            $route['routingKey'] !== null
            && $route['type'] !== null
            && $route['routingKey'] === $route['type']
        ) {
            $pattern = $route['routingKey'];

            return ($delivery->type !== '' && Str::is($pattern, $delivery->type))
                || ($delivery->routingKey !== '' && Str::is($pattern, $delivery->routingKey));
        }

        if ($route['type'] !== null && ! Str::is($route['type'], $delivery->type)) {
            return false;
        }

        if ($route['routingKey'] !== null && ! Str::is($route['routingKey'], $delivery->routingKey)) {
            return false;
        }

        return $route['queue'] !== null || $route['type'] !== null || $route['routingKey'] !== null;
    }
}
