<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Illuminate\Support\Str;
use OxidePhp\Laravel\Amqp\Attributes\Consume;
use ReflectionClass;
use ReflectionMethod;

/**
 * Maps incoming AMQP deliveries (by type, routing key, or queue pattern)
 * to container-resolved handler callables.
 */
final class EventRegistry
{
    /**
     * @var list<array{
     *     routingKey: ?string,
     *     type: ?string,
     *     queue: ?string,
     *     handler: callable|string,
     *     tries: ?int,
     *     backoff: int|list<int>|null,
     *     idempotent: bool
     * }>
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
        $this->routes[] = [
            'routingKey' => $pattern,
            'type' => $pattern,
            'queue' => $queue,
            'handler' => $handler,
            'tries' => $tries,
            'backoff' => $backoff,
            'idempotent' => $idempotent,
        ];

        return $this;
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
        $this->routes[] = [
            'routingKey' => $routingKey,
            'type' => $type,
            'queue' => $queue,
            'handler' => $handler,
            'tries' => $tries,
            'backoff' => $backoff,
            'idempotent' => $idempotent,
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
     * @return array{routingKey: ?string, type: ?string, queue: ?string, handler: callable|string, tries: ?int, backoff: int|list<int>|null, idempotent: bool}|null
     */
    public function matchRoute(Delivery $delivery): ?array
    {
        foreach ($this->routes as $route) {
            if ($this->matchesRoute($delivery, $route)) {
                return $route;
            }
        }

        return null;
    }

    /**
     * @return list<array{routingKey: ?string, type: ?string, queue: ?string, handler: callable|string, tries: ?int, backoff: int|list<int>|null, idempotent: bool}>
     */
    public function all(): array
    {
        return $this->routes;
    }

    /**
     * @param  array{routingKey: ?string, type: ?string, queue: ?string, handler: callable|string, tries: ?int, backoff: int|list<int>|null, idempotent: bool}  $route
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
