<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Queue;

use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Connectors\ConnectorInterface;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Runtime\TraceContext;

final class OxideQueueConnector implements ConnectorInterface
{
    /**
     * @param  array<string, mixed>  $defaults
     */
    public function __construct(
        private readonly AmqpTransport $transport,
        private readonly TraceContext $traceContext,
        private readonly array $defaults = [],
    ) {}

    /**
     * @param  array<string, mixed>  $config
     */
    public function connect(array $config): QueueContract
    {
        $merged = array_merge($this->defaults, $config);

        return new OxideQueue(
            transport: $this->transport,
            traceContext: $this->traceContext,
            defaultQueue: (string) ($merged['queue'] ?? $merged['default'] ?? 'default'),
            exchange: (string) ($merged['exchange'] ?? ''),
            delayStrategy: (string) ($merged['delay_strategy'] ?? 'ttl_dlx'),
            delayExchange: (string) ($merged['delay_exchange'] ?? ''),
            delayQueueSuffix: (string) ($merged['delay_queue_suffix'] ?? '.delayed'),
            confirm: (bool) ($merged['confirm'] ?? true),
            mandatory: (bool) ($merged['mandatory'] ?? false),
            deliveryMode: (int) ($merged['delivery_mode'] ?? 2),
            serviceName: (string) ($merged['service_name'] ?? ''),
            failedDisposition: (string) ($merged['failed_disposition'] ?? 'ack'),
            dispatchAfterCommit: (bool) ($merged['after_commit'] ?? false),
        );
    }
}
