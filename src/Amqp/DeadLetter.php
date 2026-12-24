<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

/**
 * A message read from a dead-letter queue through the RabbitMQ management API.
 */
final readonly class DeadLetter
{
    public const RETRY_RUN_HEADER = 'x-oxide-dlq-retry';

    /** Reasons a queue gives up on a message itself. `expired` is what delay queues do. */
    private const FAILURE_REASONS = ['rejected', 'delivery_limit', 'maxlen'];

    /**
     * @param  array<string, mixed>  $properties
     */
    public function __construct(
        public string $body,
        public array $properties,
        public string $routingKey,
    ) {}

    /**
     * @param  array<string, mixed>  $message
     */
    public static function fromApi(array $message): self
    {
        $payload = (string) ($message['payload'] ?? '');

        return new self(
            body: ($message['payload_encoding'] ?? '') === 'base64' ? (string) base64_decode($payload) : $payload,
            properties: (array) ($message['properties'] ?? []),
            routingKey: (string) ($message['routing_key'] ?? ''),
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function headers(): array
    {
        return (array) ($this->properties['headers'] ?? []);
    }

    public function property(string $name): string
    {
        $value = $this->properties[$name] ?? '';

        return is_scalar($value) ? (string) $value : '';
    }

    /**
     * The newest `x-death` entry for a real failure. Entries of retry delay queues are skipped
     * unless there is nothing else.
     *
     * @return array<string, mixed>
     */
    public function death(): array
    {
        $deaths = array_values(array_filter((array) ($this->headers()['x-death'] ?? []), is_array(...)));

        foreach ($deaths as $death) {
            if (in_array($death['reason'] ?? null, self::FAILURE_REASONS, true)) {
                return $death;
            }
        }

        return $deaths[0] ?? [];
    }

    /** The queue whose consumer gave up on the message, or '' when RabbitMQ did not record it. */
    public function originQueue(): string
    {
        return (string) ($this->death()['queue'] ?? '');
    }

    public function originalRoutingKey(): string
    {
        $death = $this->death();

        return (string) ($this->headers()[Delivery::ORIGINAL_ROUTING_KEY_HEADER]
            ?? ((array) ($death['routing-keys'] ?? []))[0]
            ?? $this->routingKey);
    }

    public function eventName(): string
    {
        return $this->property('type') !== '' ? $this->property('type') : $this->originalRoutingKey();
    }

    public function attempts(): string
    {
        $attempts = $this->headers()[Delivery::ATTEMPTS_HEADER] ?? '1';

        return is_scalar($attempts) ? (string) $attempts : '1';
    }

    /** Identifies what the publisher sent: broker headers such as `x-delivery-count` change per read. */
    public function fingerprint(): string
    {
        return hash('sha256', $this->body.serialize($this->retryProperties('')));
    }

    /**
     * Properties for sending the message back to its queue as a first attempt.
     *
     * @return array<string, mixed>
     */
    public function retryProperties(string $run): array
    {
        $originalExchange = $this->headers()[Delivery::ORIGINAL_EXCHANGE_HEADER] ?? $this->death()['exchange'] ?? '';

        $headers = array_filter(
            $this->headers(),
            static fn (string|int $name): bool => ! OxideAmqp::isBrokerHeader((string) $name),
            ARRAY_FILTER_USE_KEY,
        );
        $headers[Delivery::ATTEMPTS_HEADER] = '1';
        $headers[Delivery::ORIGINAL_EXCHANGE_HEADER] = $originalExchange;
        $headers[Delivery::ORIGINAL_ROUTING_KEY_HEADER] = $this->originalRoutingKey();
        $headers[self::RETRY_RUN_HEADER] = $run;

        $properties = $this->properties;
        // The broker refuses a `user_id` other than the publishing user.
        unset($properties['user_id'], $properties['expiration']);
        $properties['headers'] = $headers;

        return $properties;
    }
}
