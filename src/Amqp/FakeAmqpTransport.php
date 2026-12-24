<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Closure;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use OxidePhp\Laravel\Events\EventSchema;
use PHPUnit\Framework\Assert;

/**
 * In-memory AMQP transport for unit and feature testing via Oxide::fake().
 */
final class FakeAmqpTransport implements AmqpTransport
{
    /**
     * @var list<array{
     *     exchange: string,
     *     routing_key: string,
     *     body: string,
     *     decoded: mixed,
     *     options: array<string, mixed>
     * }>
     */
    private array $messages = [];

    private ?string $failureMessage = null;

    /**
     * @param  array<string, mixed>  $options
     */
    public function publish(string $exchange, string $routingKey, string $body, array $options = []): void
    {
        if ($this->failureMessage !== null) {
            throw new AmqpPublishException($this->failureMessage);
        }

        $decoded = null;
        if ($body !== '') {
            $maybeJson = json_decode($body, true);
            if (json_last_error() === JSON_ERROR_NONE) {
                $decoded = $maybeJson;
            }
        }

        $this->messages[] = [
            'exchange' => $exchange,
            'routing_key' => $routingKey,
            'body' => $body,
            'decoded' => $decoded,
            'options' => $options,
        ];
    }

    public function isAvailable(): bool
    {
        return true;
    }

    public function shouldFailWith(?string $message): self
    {
        $this->failureMessage = $message;

        return $this;
    }

    /**
     * @return list<array{
     *     exchange: string,
     *     routing_key: string,
     *     body: string,
     *     decoded: mixed,
     *     options: array<string, mixed>
     * }>
     */
    public function published(?string $routingKey = null, ?string $exchange = null): array
    {
        return array_values(array_filter(
            $this->messages,
            static function (array $msg) use ($routingKey, $exchange): bool {
                if ($routingKey !== null && $msg['routing_key'] !== $routingKey) {
                    return false;
                }
                if ($exchange !== null && $msg['exchange'] !== $exchange) {
                    return false;
                }

                return true;
            }
        ));
    }

    /**
     * @param  (Closure(array{exchange: string, routing_key: string, body: string, decoded: mixed, options: array<string, mixed>}): bool)|null  $callback
     */
    public function assertPublished(string $routingKey, ?Closure $callback = null, ?string $exchange = null): void
    {
        $matches = $this->filterMatches($routingKey, $callback, $exchange);

        Assert::assertNotEmpty(
            $matches,
            sprintf(
                'Expected an AMQP message to be published to routing key [%s]%s, but none matched.',
                $routingKey,
                $exchange !== null ? " on exchange [{$exchange}]" : ''
            )
        );
    }

    /**
     * @param  (Closure(array{exchange: string, routing_key: string, body: string, decoded: mixed, options: array<string, mixed>}): bool)|null  $callback
     */
    public function assertPublishedTimes(string $routingKey, int $expectedTimes, ?Closure $callback = null, ?string $exchange = null): void
    {
        $matches = $this->filterMatches($routingKey, $callback, $exchange);
        $actual = count($matches);

        Assert::assertSame(
            $expectedTimes,
            $actual,
            sprintf(
                'Expected [%d] AMQP messages on routing key [%s], but [%d] were published.',
                $expectedTimes,
                $routingKey,
                $actual
            )
        );
    }

    public function assertNothingPublished(): void
    {
        Assert::assertCount(
            0,
            $this->messages,
            sprintf('Expected no AMQP messages to be published, but [%d] were recorded.', count($this->messages))
        );
    }

    public function reset(): void
    {
        $this->messages = [];
        $this->failureMessage = null;
    }

    /**
     * @param  (Closure(array{exchange: string, routing_key: string, body: string, decoded: mixed, options: array<string, mixed>}): bool)|null  $callback
     * @return list<array{exchange: string, routing_key: string, body: string, decoded: mixed, options: array<string, mixed>}>
     */
    private function filterMatches(string $routingKey, ?Closure $callback, ?string $exchange): array
    {
        $event = EventSchema::event($routingKey);
        $candidates = $this->published($event->name ?? $routingKey, $exchange);
        if ($event !== null) {
            $version = (string) $event->version;
            $candidates = array_values(array_filter(
                $candidates,
                static fn (array $msg): bool => ($msg['options']['headers'][Delivery::EVENT_VERSION_HEADER] ?? null) === $version,
            ));
        }
        if ($callback === null) {
            return $candidates;
        }

        return array_values(array_filter($candidates, $callback));
    }
}
