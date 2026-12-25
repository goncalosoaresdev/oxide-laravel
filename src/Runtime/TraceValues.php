<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Runtime;

/**
 * What `TraceContext` knows about the current request or delivery. Bound as scoped, so workers that reuse
 * the application drop it with the rest of the request.
 */
final class TraceValues
{
    public ?string $requestId = null;

    public ?string $traceparent = null;

    public ?string $tracestate = null;
}
