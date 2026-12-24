<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;

final class NativeOxideAmqpTransport implements AmqpTransport
{
    /**
     * @param  array<string, mixed>  $options
     */
    public function publish(string $exchange, string $routingKey, string $body, array $options = []): void
    {
        if (! $this->isAvailable()) {
            throw new AmqpPublishException(
                'oxide_amqp_publish() is not available in this PHP runtime. '
                .'Run inside OxidePHP with OXIDE_AMQP_URL configured (artisan needs an image newer than v0.0.9), or call Oxide::fake() in tests.'
            );
        }

        $delayMs = (int) ($options['delay_ms'] ?? 0);
        unset($options['delay_ms']);

        if ($delayMs > 0) {
            if (! function_exists('oxide_amqp_publish_delayed')) {
                throw new AmqpPublishException(
                    'Delayed messages need an OxidePHP runtime with oxide_amqp_publish_delayed(). Update the runtime image.'
                );
            }
            $ok = \oxide_amqp_publish_delayed($exchange, $routingKey, $body, $delayMs, $options);
        } else {
            $ok = \oxide_amqp_publish($exchange, $routingKey, $body, $options);
        }

        if (! $ok) {
            $reason = function_exists('oxide_amqp_last_error')
                ? \oxide_amqp_last_error()
                : 'Unknown OxidePHP AMQP publish error';

            throw new AmqpPublishException(
                sprintf(
                    'Failed to publish AMQP message to exchange "%s" (routing key "%s"): %s',
                    $exchange,
                    $routingKey,
                    $reason !== '' ? $reason : 'publish returned false'
                )
            );
        }
    }

    public function isAvailable(): bool
    {
        return function_exists('oxide_amqp_publish');
    }
}
