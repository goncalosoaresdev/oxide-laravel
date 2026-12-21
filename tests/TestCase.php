<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Orchestra\Testbench\TestCase as OrchestraTestCase;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\OxideServiceProvider;

abstract class TestCase extends OrchestraTestCase
{
    /**
     * @param  \Illuminate\Foundation\Application  $app
     * @return list<class-string>
     */
    protected function getPackageProviders($app): array
    {
        return [
            OxideServiceProvider::class,
        ];
    }

    /**
     * @param  \Illuminate\Foundation\Application  $app
     * @return array<string, class-string>
     */
    protected function getPackageAliases($app): array
    {
        return [
            'Oxide' => Oxide::class,
        ];
    }

    /**
     * @param  \Illuminate\Foundation\Application  $app
     */
    protected function defineEnvironment($app): void
    {
        $app['config']->set('oxide.service_name', 'billing-service');
        $app['config']->set('queue.default', 'oxide_amqp');
        $app['config']->set('queue.connections.oxide_amqp', [
            'driver' => 'oxide_amqp',
            'queue' => 'default',
            'exchange' => '',
            'delay_strategy' => 'ttl_dlx',
            'delay_exchange' => '',
            'delay_queue_suffix' => '.delayed',
            'confirm' => true,
            'delivery_mode' => 2,
            'failed_disposition' => 'ack',
        ]);
    }

    /**
     * Build a raw AMQP delivery array matching OxidePHP's C SAPI bridge structure.
     *
     * @param  array<string, mixed>  $published
     * @param  array<string, mixed>  $overrides
     * @return array<string, mixed>
     */
    protected function deliveryFromPublished(array $published, array $overrides = []): array
    {
        $options = is_array($published['options'] ?? null) ? $published['options'] : [];

        return array_merge([
            'queue' => (string) ($published['routing_key'] ?? 'default'),
            'consumer_tag' => 'oxidephp-test-1',
            'delivery_tag' => 1,
            'redelivered' => false,
            'exchange' => (string) ($published['exchange'] ?? ''),
            'routing_key' => (string) ($published['routing_key'] ?? 'default'),
            'body' => (string) ($published['body'] ?? ''),
            'headers' => is_array($options['headers'] ?? null) ? $options['headers'] : [],
            'content_type' => (string) ($options['content_type'] ?? 'application/json'),
            'content_encoding' => (string) ($options['content_encoding'] ?? ''),
            'correlation_id' => (string) ($options['correlation_id'] ?? ''),
            'reply_to' => (string) ($options['reply_to'] ?? ''),
            'message_id' => (string) ($options['message_id'] ?? ''),
            'type' => (string) ($options['type'] ?? ''),
            'app_id' => (string) ($options['app_id'] ?? ''),
            'user_id' => (string) ($options['user_id'] ?? ''),
            'expiration' => (string) ($options['expiration'] ?? ''),
            'timestamp' => (int) ($options['timestamp'] ?? time()),
            'priority' => (int) ($options['priority'] ?? 0),
            'delivery_mode' => (int) ($options['delivery_mode'] ?? 2),
        ], $overrides);
    }
}
