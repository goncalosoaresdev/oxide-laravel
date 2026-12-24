<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

/**
 * Typed wrapper around the delivery array provided by OxidePHP's
 * `oxide_handle_amqp_delivery()` C SAPI bridge.
 */
final readonly class Delivery
{
    public const QUEUE_JOB_HEADER = 'x-oxide-queue-job';
    public const ATTEMPTS_HEADER = 'x-oxide-attempts';
    public const ORIGINAL_EXCHANGE_HEADER = 'x-oxide-original-exchange';
    public const ORIGINAL_ROUTING_KEY_HEADER = 'x-oxide-original-routing-key';
    public const EVENT_VERSION_HEADER = 'x-oxide-event-version';
    public const QUEUE_JOB_TYPE = 'laravel.queue.job';

    /**
     * @param  array<string, mixed>  $headers
     */
    public function __construct(
        public string $queue,
        public string $consumerTag,
        public int $deliveryTag,
        public bool $redelivered,
        public string $exchange,
        public string $routingKey,
        public string $body,
        public array $headers = [],
        public string $contentType = '',
        public string $contentEncoding = '',
        public string $correlationId = '',
        public string $replyTo = '',
        public string $messageId = '',
        public string $type = '',
        public string $appId = '',
        public string $userId = '',
        public string $expiration = '',
        public int $timestamp = 0,
        public int $priority = 0,
        public int $deliveryMode = 2,
    ) {}

    /**
     * @param  array<string, mixed>  $raw
     */
    public static function fromArray(array $raw): self
    {
        $headers = is_array($raw['headers'] ?? null) ? $raw['headers'] : [];
        $exchange = (string) ($raw['exchange'] ?? '');
        $routingKey = (string) ($raw['routing_key'] ?? '');

        // A retried event comes back through the default exchange, addressed to its queue. Show
        // handlers where it was first published, so they match and behave as on the first attempt.
        if ($exchange === '' && is_scalar($headers[self::ORIGINAL_ROUTING_KEY_HEADER] ?? null)) {
            $routingKey = (string) $headers[self::ORIGINAL_ROUTING_KEY_HEADER];
            $originalExchange = $headers[self::ORIGINAL_EXCHANGE_HEADER] ?? '';
            $exchange = is_scalar($originalExchange) ? (string) $originalExchange : '';
        }

        return new self(
            queue: (string) ($raw['queue'] ?? ''),
            consumerTag: (string) ($raw['consumer_tag'] ?? ''),
            deliveryTag: (int) ($raw['delivery_tag'] ?? 0),
            redelivered: (bool) ($raw['redelivered'] ?? false),
            exchange: $exchange,
            routingKey: $routingKey,
            body: (string) ($raw['body'] ?? ''),
            headers: $headers,
            contentType: (string) ($raw['content_type'] ?? ''),
            contentEncoding: (string) ($raw['content_encoding'] ?? ''),
            correlationId: (string) ($raw['correlation_id'] ?? ''),
            replyTo: (string) ($raw['reply_to'] ?? ''),
            messageId: (string) ($raw['message_id'] ?? ''),
            type: (string) ($raw['type'] ?? ''),
            appId: (string) ($raw['app_id'] ?? ''),
            userId: (string) ($raw['user_id'] ?? ''),
            expiration: (string) ($raw['expiration'] ?? ''),
            timestamp: (int) ($raw['timestamp'] ?? 0),
            priority: (int) ($raw['priority'] ?? 0),
            deliveryMode: (int) ($raw['delivery_mode'] ?? 2),
        );
    }

    /**
     * Case-insensitive AMQP header lookup.
     */
    public function header(string $name, mixed $default = null): mixed
    {
        if (array_key_exists($name, $this->headers)) {
            return $this->headers[$name];
        }

        $needle = strtolower($name);
        foreach ($this->headers as $key => $value) {
            if (strtolower((string) $key) === $needle) {
                return $value;
            }
        }

        return $default;
    }

    /**
     * Decode the body as JSON if applicable, otherwise return the raw string (or null when empty).
     */
    public function payload(): mixed
    {
        if ($this->body === '') {
            return null;
        }

        $looksJson = str_contains(strtolower($this->contentType), 'json')
            || $this->body[0] === '{'
            || $this->body[0] === '[';

        if ($looksJson) {
            $decoded = json_decode($this->body, true);
            if (json_last_error() === JSON_ERROR_NONE) {
                return $decoded;
            }
        }

        return $this->body;
    }

    /**
     * Detect whether this AMQP delivery contains a standard Laravel Queue job payload.
     */
    public function isLaravelQueueJob(): bool
    {
        $marker = $this->header(self::QUEUE_JOB_HEADER);
        if ($marker !== null && in_array(strtolower((string) $marker), ['1', 'true', 'yes'], true)) {
            return true;
        }

        if ($this->type === self::QUEUE_JOB_TYPE) {
            return true;
        }

        $decoded = $this->payload();

        return is_array($decoded)
            && is_string($decoded['job'] ?? null)
            && $decoded['job'] !== ''
            && array_key_exists('data', $decoded)
            && (isset($decoded['uuid']) || isset($decoded['id']));
    }

    /**
     * Return the 1-indexed delivery attempt count.
     */
    public function attempts(): int
    {
        $oxideAttempts = $this->header(self::ATTEMPTS_HEADER);
        if (is_numeric($oxideAttempts) && (int) $oxideAttempts > 0) {
            return (int) $oxideAttempts;
        }

        $deliveryCount = $this->header('x-delivery-count');
        if (is_numeric($deliveryCount) && (int) $deliveryCount >= 0) {
            return (int) $deliveryCount + 1;
        }

        return $this->redelivered ? 2 : 1;
    }

    /**
     * Version of the #[Event] class it was published from; 1 for events published without a class.
     */
    public function eventVersion(): int
    {
        $version = $this->header(self::EVENT_VERSION_HEADER);

        return is_numeric($version) ? (int) $version : 1;
    }

    /**
     * Event routing key name resolved in priority order: type -> routing_key -> queue.
     */
    public function eventName(): string
    {
        if ($this->type !== '') {
            return $this->type;
        }
        if ($this->routingKey !== '') {
            return $this->routingKey;
        }

        return $this->queue !== '' ? $this->queue : 'amqp.message';
    }

    /**
     * @return array<string, mixed>
     */
    public function toArray(): array
    {
        return [
            'queue' => $this->queue,
            'consumer_tag' => $this->consumerTag,
            'delivery_tag' => $this->deliveryTag,
            'redelivered' => $this->redelivered,
            'exchange' => $this->exchange,
            'routing_key' => $this->routingKey,
            'body' => $this->body,
            'headers' => $this->headers,
            'content_type' => $this->contentType,
            'content_encoding' => $this->contentEncoding,
            'correlation_id' => $this->correlationId,
            'reply_to' => $this->replyTo,
            'message_id' => $this->messageId,
            'type' => $this->type,
            'app_id' => $this->appId,
            'user_id' => $this->userId,
            'expiration' => $this->expiration,
            'timestamp' => $this->timestamp,
            'priority' => $this->priority,
            'delivery_mode' => $this->deliveryMode,
        ];
    }
}
