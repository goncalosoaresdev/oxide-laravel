<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Runtime;

use Illuminate\Contracts\Container\Container;
use Illuminate\Http\Request;
use Illuminate\Log\Context\Repository as ContextRepository;
use OxidePhp\Laravel\Amqp\Delivery;

/**
 * Holds per-request / per-delivery distributed tracing metadata
 * (X-Request-Id, W3C traceparent, tracestate) and synchronizes it
 * across HTTP requests, Laravel Context/logs, and AMQP messages.
 */
final class TraceContext
{
    /**
     * @param  array<string, mixed>  $config
     */
    public function __construct(
        private readonly Container $container,
        private readonly array $config = [],
    ) {}

    public function requestId(): ?string
    {
        return $this->values()->requestId;
    }

    public function traceparent(): ?string
    {
        return $this->values()->traceparent;
    }

    public function tracestate(): ?string
    {
        return $this->values()->tracestate;
    }

    public function set(?string $requestId, ?string $traceparent = null, ?string $tracestate = null): void
    {
        $values = $this->values();
        $values->requestId = $this->normalize($requestId);
        $values->traceparent = $this->normalize($traceparent);
        $values->tracestate = $this->normalize($tracestate);

        if (! $this->isEnabled()) {
            return;
        }

        $context = $this->toLogContext();
        if ($context === []) {
            return;
        }

        if (($this->config['sync_laravel_context'] ?? true) && $this->container->bound(ContextRepository::class)) {
            /** @var ContextRepository $repo */
            $repo = $this->container->make(ContextRepository::class);
            $repo->add($context);
        }

        if (($this->config['sync_log_context'] ?? true) && $this->container->bound('log')) {
            $log = $this->container->make('log');
            if (is_object($log) && method_exists($log, 'withContext')) {
                $log->withContext($context);
            }
        }
    }

    public function captureFromRequest(Request $request): void
    {
        if (! $this->isEnabled()) {
            return;
        }

        $reqIdHeader = (string) ($this->config['request_id_header'] ?? 'X-Request-Id');
        $traceHeader = (string) ($this->config['traceparent_header'] ?? 'traceparent');
        $stateHeader = (string) ($this->config['tracestate_header'] ?? 'tracestate');

        $requestId = $request->headers->get($reqIdHeader);
        $traceparent = $request->headers->get($traceHeader);
        $tracestate = $request->headers->get($stateHeader);

        $this->set(
            is_string($requestId) ? $requestId : null,
            is_string($traceparent) ? $traceparent : null,
            is_string($tracestate) ? $tracestate : null,
        );
    }

    public function captureFromDelivery(Delivery $delivery): void
    {
        if (! $this->isEnabled()) {
            return;
        }

        $reqIdHeader = (string) ($this->config['request_id_header'] ?? 'X-Request-Id');
        $traceHeader = (string) ($this->config['traceparent_header'] ?? 'traceparent');
        $stateHeader = (string) ($this->config['tracestate_header'] ?? 'tracestate');

        $requestId = $delivery->header($reqIdHeader) ?? ($delivery->correlationId !== '' ? $delivery->correlationId : null);
        $traceparent = $delivery->header($traceHeader);
        $tracestate = $delivery->header($stateHeader);

        $this->set(
            is_scalar($requestId) ? (string) $requestId : null,
            is_scalar($traceparent) ? (string) $traceparent : null,
            is_scalar($tracestate) ? (string) $tracestate : null,
        );
    }

    /**
     * Build AMQP headers carrying active trace context without overwriting caller-provided values.
     *
     * @param  array<string, mixed>  $existingHeaders
     * @return array<string, mixed>
     */
    public function injectIntoAmqpHeaders(array $existingHeaders = []): array
    {
        if (! $this->isEnabled()) {
            return $existingHeaders;
        }

        $reqIdHeader = strtolower((string) ($this->config['request_id_header'] ?? 'X-Request-Id'));
        $traceHeader = strtolower((string) ($this->config['traceparent_header'] ?? 'traceparent'));
        $stateHeader = strtolower((string) ($this->config['tracestate_header'] ?? 'tracestate'));

        $existingLower = array_change_key_case($existingHeaders, CASE_LOWER);
        $values = $this->values();

        if ($values->requestId !== null && ! array_key_exists($reqIdHeader, $existingLower)) {
            $existingHeaders[$reqIdHeader] = $values->requestId;
        }
        if ($values->traceparent !== null && ! array_key_exists($traceHeader, $existingLower)) {
            $existingHeaders[$traceHeader] = $values->traceparent;
        }
        if ($values->tracestate !== null && ! array_key_exists($stateHeader, $existingLower)) {
            $existingHeaders[$stateHeader] = $values->tracestate;
        }

        return $existingHeaders;
    }

    /**
     * @return array<string, string>
     */
    public function toLogContext(): array
    {
        $values = $this->values();
        $ctx = [];
        if ($values->requestId !== null) {
            $ctx['request_id'] = $values->requestId;
        }
        if ($values->traceparent !== null) {
            $ctx['traceparent'] = $values->traceparent;
        }
        if ($values->tracestate !== null) {
            $ctx['tracestate'] = $values->tracestate;
        }

        return $ctx;
    }

    public function reset(): void
    {
        $values = $this->values();
        $values->requestId = null;
        $values->traceparent = null;
        $values->tracestate = null;
    }

    private function values(): TraceValues
    {
        return $this->container->make(TraceValues::class);
    }

    private function isEnabled(): bool
    {
        return (bool) ($this->config['enabled'] ?? true);
    }

    private function normalize(?string $value): ?string
    {
        if ($value === null) {
            return null;
        }
        $trimmed = trim($value);

        return $trimmed !== '' ? $trimmed : null;
    }
}
