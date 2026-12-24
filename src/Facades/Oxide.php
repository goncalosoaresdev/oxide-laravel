<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Facades;

use Illuminate\Queue\QueueManager;
use Illuminate\Support\Facades\Facade;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\FakeAmqpTransport;
use OxidePhp\Laravel\Amqp\OxideAmqp;
use OxidePhp\Laravel\Queue\OxideQueue;
use RuntimeException;

/**
 * @method static void publish(string|object $routingKey, mixed $payload = null, ?string $exchange = null, array<string, mixed> $options = [])
 * @method static void publishRaw(string $exchange, string $routingKey, string $body, array<string, mixed> $options = [])
 * @method static bool isOxideRuntime()
 * @method static AmqpTransport transport()
 *
 * @see OxideAmqp
 */
final class Oxide extends Facade
{
    /**
     * Swap the AMQP transport for an in-memory FakeAmqpTransport across both
     * the Oxide facade and the `oxide_amqp` Laravel queue driver.
     */
    public static function fake(): FakeAmqpTransport
    {
        $app = static::getFacadeApplication();
        if ($app === null) {
            throw new RuntimeException('A facade root has not been set.');
        }

        $fake = new FakeAmqpTransport();

        $app->instance(AmqpTransport::class, $fake);

        /** @var OxideAmqp $oxide */
        $oxide = $app->make(OxideAmqp::class);
        $oxide->setTransport($fake);

        // Update any already-resolved `oxide_amqp` queue connection to use the fake transport
        if ($app->resolved('queue')) {
            $manager = $app->make('queue');
            if ($manager instanceof QueueManager) {
                $connectionName = (string) $app->make('config')->get('oxide.queue.connection', 'oxide_amqp');
                if ($manager->connected($connectionName)) {
                    $connection = $manager->connection($connectionName);
                    if ($connection instanceof OxideQueue) {
                        $connection->setTransport($fake);
                    }
                }
            }
        }

        return $fake;
    }

    protected static function getFacadeAccessor(): string
    {
        return OxideAmqp::class;
    }
}
