<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Illuminate\Support\Str;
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
        private readonly ?Outbox $outbox = null,
    ) {}

    /**
     * Publish an event or payload (automatically JSON-encoded when array/object)
     * with broker confirms, service metadata, and trace context propagation.
     *
     * With the outbox enabled, an event published inside a database transaction is stored with it
     * and sent after the commit.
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
        $options['mandatory'] ??= (bool) ($this->config['mandatory'] ?? false);

        // Retries and redeliveries keep this ID, so consumers can recognise a duplicate.
        if (($options['message_id'] ?? '') === '') {
            $options['message_id'] = (string) Str::uuid7();
        }

        $serviceName = (string) ($this->config['service_name'] ?? '');
        if (! isset($options['app_id']) && $serviceName !== '') {
            $options['app_id'] = $serviceName;
        }

        // Oxide::fake() records events at once: tests often run inside a transaction that never commits.
        if ($this->outbox !== null && ! $this->transport instanceof FakeAmqpTransport && $this->outbox->shouldStore()) {
            $this->outbox->store($this->transport, $exchange, $routingKey, $body, $options);

            return;
        }

        $this->transport->publish($exchange, $routingKey, $body, $options);
    }

    /**
     * Send a failed event back to the queue it came from, and only there, after `$delaySeconds`.
     *
     * @throws AmqpPublishException
     */
    public function retry(Delivery $delivery, int $delaySeconds = 0): void
    {
        $headers = array_filter(
            $delivery->headers,
            static fn (string|int $name): bool => ! self::isBrokerHeader((string) $name),
            ARRAY_FILTER_USE_KEY,
        );
        $headers[Delivery::ATTEMPTS_HEADER] = (string) ($delivery->attempts() + 1);
        $headers[Delivery::ORIGINAL_EXCHANGE_HEADER] = $delivery->exchange;
        $headers[Delivery::ORIGINAL_ROUTING_KEY_HEADER] = $delivery->routingKey;

        $options = array_filter([
            'content_type' => $delivery->contentType,
            'content_encoding' => $delivery->contentEncoding,
            'correlation_id' => $delivery->correlationId,
            'reply_to' => $delivery->replyTo,
            'message_id' => $delivery->messageId,
            'type' => $delivery->type,
            'app_id' => $delivery->appId,
            'timestamp' => $delivery->timestamp,
            'priority' => $delivery->priority,
            // `user_id` is left out: the broker refuses one that is not the publishing user.
        ]);
        $options['headers'] = $headers;
        $options['delivery_mode'] = $delivery->deliveryMode;
        // The original is acked after this, so the broker must have stored the copy.
        $options['confirm'] = true;
        $options['mandatory'] = true;

        if ($delaySeconds > 0) {
            $options['delay_ms'] = $delaySeconds * 1000;
        }

        $this->transport->publish('', $delivery->queue, $delivery->body, $options);
    }

    /**
     * Headers RabbitMQ adds while moving a message around. They describe one trip through the
     * broker and must not be copied onto a new message.
     */
    public static function isBrokerHeader(string $name): bool
    {
        $name = strtolower($name);

        return in_array($name, ['x-death', 'x-delivery-count', 'x-acquired-count'], true)
            || str_starts_with($name, 'x-first-death-')
            || str_starts_with($name, 'x-last-death-');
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
