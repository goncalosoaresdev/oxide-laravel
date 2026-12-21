<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp\Contracts;

use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;

interface AmqpTransport
{
    /**
     * Publish a message to RabbitMQ / AMQP.
     *
     * @param  array<string, mixed>  $options
     *
     * @throws AmqpPublishException
     */
    public function publish(string $exchange, string $routingKey, string $body, array $options = []): void;

    /**
     * Whether the underlying transport is ready to publish messages.
     */
    public function isAvailable(): bool;
}
