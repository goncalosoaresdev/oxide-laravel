<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use Closure;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;

/** Like FakeAmqpTransport, but treated as a real broker, so the outbox applies. */
final class RecordingTransport implements AmqpTransport
{
    /** @var list<array{exchange: string, routing_key: string, body: string, options: array<string, mixed>}> */
    public array $messages = [];

    public bool $down = false;

    public int $tries = 0;

    public ?Closure $onPublish = null;

    public function publish(string $exchange, string $routingKey, string $body, array $options = []): void
    {
        $this->tries++;
        if ($this->down) {
            throw new AmqpPublishException('broker is down');
        }
        if ($this->onPublish !== null) {
            ($this->onPublish)();
        }
        $this->messages[] = ['exchange' => $exchange, 'routing_key' => $routingKey, 'body' => $body, 'options' => $options];
    }

    public function isAvailable(): bool
    {
        return true;
    }
}
