<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use JsonException;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use OxidePhp\Laravel\Runtime\TraceContext;

/**
 * High-level OxidePHP AMQP publisher & runtime helper exposed via the `Oxide` facade.
 */
final class OxideAmqp
{
    /**
     * @param  array<string, mixed>  $config
     */
    public function __construct(
        private AmqpTransport $transport,
        private readonly TraceContext $traceContext,
        private readonly array $config = [],
    ) {}

    /**
     * Publish an event or payload (automatically JSON-encoded when array/object)
     * with broker confirms, service metadata, and trace context propagation.
     *
     * @param  array<string, mixed>  $options
     */
    public function publish(
        string $routingKey,
        mixed $payload,
        ?string $exchange = null,
        array $options = [],
    ): void {
        $targetExchange = $exchange ?? (string) ($this->config['default_exchange'] ?? 'domain.events');

        if (is_string($payload)) {
            $body = $payload;
        } else {
            try {
                $body = json_encode($payload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
            } catch (JsonException $e) {
                throw new AmqpPublishException('Failed to JSON-encode AMQP payload: '.$e->getMessage(), 0, $e);
            }
            $options['content_type'] ??= 'application/json';
        }

        $this->publishRaw($targetExchange, $routingKey, $body, $options);
    }

    /**
     * Publish a raw string body to an explicit exchange and routing key.
     *
     * @param  array<string, mixed>  $options
     */
    public function publishRaw(
        string $exchange,
        string $routingKey,
        string $body,
        array $options = [],
    ): void {
        $headers = is_array($options['headers'] ?? null) ? $options['headers'] : [];
        $options['headers'] = $this->traceContext->injectIntoAmqpHeaders($headers);

        if (! isset($options['correlation_id']) && $this->traceContext->requestId() !== null) {
            $options['correlation_id'] = $this->traceContext->requestId();
        }

        $options['delivery_mode'] ??= (int) ($this->config['delivery_mode'] ?? 2);
        $options['confirm'] ??= (bool) ($this->config['confirm'] ?? true);

        $serviceName = (string) ($this->config['service_name'] ?? '');
        if (! isset($options['app_id']) && $serviceName !== '') {
            $options['app_id'] = $serviceName;
        }

        $this->transport->publish($exchange, $routingKey, $body, $options);
    }

    public function isOxideRuntime(): bool
    {
        return function_exists('oxide_handle_laravel_request')
            || function_exists('oxide_handle_amqp_delivery')
            || function_exists('oxide_amqp_publish');
    }

    public function transport(): AmqpTransport
    {
        return $this->transport;
    }

    public function setTransport(AmqpTransport $transport): void
    {
        $this->transport = $transport;
    }
}
