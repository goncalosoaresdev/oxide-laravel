<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Closure;
use ReflectionFunction;
use ReflectionMethod;
use ReflectionParameter;

/** @internal */
final class HandlerParameters
{
    /**
     * Parameters of an event handler, or none when it does not exist (yet).
     *
     * @return list<ReflectionParameter>
     */
    public static function of(callable|string $handler): array
    {
        if (is_string($handler) && ! is_callable($handler)) {
            [$class, $method] = explode('@', $handler, 2) + [1 => '__invoke'];

            return method_exists($class, $method) ? (new ReflectionMethod($class, $method))->getParameters() : [];
        }

        return (new ReflectionFunction(Closure::fromCallable($handler)))->getParameters();
    }
}
