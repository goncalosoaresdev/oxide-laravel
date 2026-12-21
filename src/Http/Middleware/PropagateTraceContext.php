<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Http\Middleware;

use Closure;
use Illuminate\Http\Request;
use OxidePhp\Laravel\Runtime\TraceContext;
use Symfony\Component\HttpFoundation\Response;

/**
 * Captures X-Request-Id and W3C traceparent/tracestate headers from incoming
 * HTTP requests into Oxide's TraceContext (and Laravel Context/logs) so that
 * any queued jobs or AMQP events dispatched during the request automatically
 * inherit the trace headers.
 */
final class PropagateTraceContext
{
    public function __construct(
        private readonly TraceContext $traceContext,
    ) {}

    /**
     * @param  Closure(Request): Response  $next
     */
    public function handle(Request $request, Closure $next): Response
    {
        $this->traceContext->captureFromRequest($request);

        $response = $next($request);

        $requestId = $this->traceContext->requestId();
        if ($requestId !== null && ! $response->headers->has('X-Request-Id')) {
            $response->headers->set('X-Request-Id', $requestId);
        }

        $traceparent = $this->traceContext->traceparent();
        if ($traceparent !== null && ! $response->headers->has('traceparent')) {
            $response->headers->set('traceparent', $traceparent);
        }

        return $response;
    }
}
