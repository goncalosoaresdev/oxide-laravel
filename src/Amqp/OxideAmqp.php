<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Illuminate\Support\Str;
use InvalidArgumentException;
use JsonException;
use LogicException;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use OxidePhp\Laravel\Events\EventSchema;
use OxidePhp\Laravel\Runtime\TraceContext;
use Stringable;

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
     * Pass an object whose class has the #[Event] attribute instead of a routing key and payload to
     * publish it under its own name and version: `publish(new OrderCreated(42))`.
     *
     * @param  array<string, mixed>  $options
     */
    public function publish(
        string|object $routingKey,
        mixed $payload = null,
        ?string $exchange = null,
        array $options = [],
    ): void {
        if ($routingKey instanceof Stringable && EventSchema::event($routingKey::class) === null) {
            $routingKey = (string) $routingKey;
        }
        if (is_object($routingKey)) {
            $object = $routingKey;
            $event = EventSchema::event($object::class)
                ?? throw new InvalidArgumentException('['.$object::class.'] needs the #[Event] attribute to be published.');
            $this->checkListed($object::class);

            $routingKey = $event->name;
            $payload = EventSchema::toPayload($object);
            $exchange ??= $event->exchange;
            $options['type'] ??= $event->name;
            $options['headers'] = [Delivery::EVENT_VERSION_HEADER => (string) $event->version]
                + (is_array($options['headers'] ?? null) ? $options['headers'] : []);
        }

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

    /** An event missing from the list would also be missing from the contract that CI checks. */
    private function checkListed(string $class): void
    {
        $events = (array) ($this->config['events'] ?? []);
        if (($this->config['check_events'] ?? false) && $events !== [] && ! in_array($class, $events, true)) {
            throw new LogicException("Add [{$class}] to `oxide.amqp.events`, so `oxide:events:check` covers it.");
        }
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
