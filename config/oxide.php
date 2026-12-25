<?php

declare(strict_types=1);

return [
    /*
    |--------------------------------------------------------------------------
    | Service Identity
    |--------------------------------------------------------------------------
    |
    | Identifies this service in AMQP `app_id` metadata and outgoing headers.
    |
    */
    'service_name' => env('OXIDE_SERVICE_NAME', env('APP_NAME', 'laravel')),

    /*
    |--------------------------------------------------------------------------
    | Native OxidePHP AMQP Queue Configuration
    |--------------------------------------------------------------------------
    |
    | Defaults used by the `oxide_amqp` Laravel queue driver. You can also
    | override any of these per connection in `config/queue.php`:
    |
    |   'oxide_amqp' => [
    |       'driver' => 'oxide_amqp',
    |       'queue' => env('OXIDE_AMQP_QUEUE', 'default'),
    |       'exchange' => env('OXIDE_AMQP_QUEUE_EXCHANGE', ''),
    |       'delay_strategy' => env('OXIDE_AMQP_DELAY_STRATEGY', 'ttl_dlx'),
    |       'delay_queue_suffix' => '.delayed',
    |       'confirm' => true,
    |       'delivery_mode' => 2,
    |       'failed_disposition' => 'ack', // 'ack' (recorded in failed_jobs) | 'nack' (route to DLX)
    |   ],
    |
    */
    'queue' => [
        'connection' => env('OXIDE_QUEUE_CONNECTION', 'oxide_amqp'),
        'exchange' => env('OXIDE_AMQP_QUEUE_EXCHANGE', ''),
        'default' => env('OXIDE_AMQP_QUEUE', 'default'),
        'confirm' => (bool) env('OXIDE_AMQP_CONFIRM', true),
        'mandatory' => (bool) env('OXIDE_AMQP_MANDATORY', false),
        'delivery_mode' => (int) env('OXIDE_AMQP_DELIVERY_MODE', 2),

        /*
         * Delayed job delivery strategy:
         * - 'ttl_dlx': the runtime declares one self-expiring queue per target and delay length,
         *              which dead-letters the job back to the target queue. Works with stock
         *              RabbitMQ; the AMQP user needs `configure` permission on `*.delayed.*`.
         *              With `delay_exchange` set, jobs go to that exchange as
         *              `{queue}{delay_queue_suffix}` with a per-message `expiration` instead, and
         *              you must declare the queues yourself.
         * - 'delayed_exchange': publishes to `delay_exchange` with an `x-delay` header
         *              (for RabbitMQ delayed-message exchange plugin).
         * - 'immediate': ignores delay and publishes directly to the target queue.
         */
        'delay_strategy' => env('OXIDE_AMQP_DELAY_STRATEGY', 'ttl_dlx'),
        'delay_exchange' => env('OXIDE_AMQP_DELAY_EXCHANGE', ''),
        'delay_queue_suffix' => env('OXIDE_AMQP_DELAY_QUEUE_SUFFIX', '.delayed'),

        /*
         * Broker disposition once a job exceeds max tries and is logged to `failed_jobs`:
         * - 'ack': acknowledge the broker delivery after recording in `failed_jobs` (default).
         * - 'nack': negative-acknowledge without requeue so RabbitMQ routes it to a DLX too.
         */
        'failed_disposition' => env('OXIDE_AMQP_FAILED_DISPOSITION', 'ack'),
    ],

    /*
    |--------------------------------------------------------------------------
    | Domain Event Bus & Consumer Routing
    |--------------------------------------------------------------------------
    |
    | Map incoming AMQP event names / routing keys to invokable or Class@method
    | handlers, or register classes annotated with #[Consume(...)].
    |
    */
    'amqp' => [
        'default_exchange' => env('OXIDE_AMQP_EXCHANGE', 'domain.events'),
        'confirm' => (bool) env('OXIDE_AMQP_CONFIRM', true),
        'delivery_mode' => (int) env('OXIDE_AMQP_DELIVERY_MODE', 2),

        /*
         * Throw when a published event reaches no queue. Off by default, because an event that
         * nobody consumes yet can be normal. Needs `confirm`.
         */
        'mandatory' => (bool) env('OXIDE_EVENTS_MANDATORY', false),

        /*
         * Retries for handlers that throw. #[Consume(tries: 5, backoff: [5, 30, 120])] overrides
         * this per handler. After the last try the event goes to the queue's dead-letter exchange;
         * RabbitMQ deletes it if the queue has none. With 1 try, `OXIDE_AMQP_ON_ERROR` applies.
         */
        'retry' => [
            'tries' => (int) env('OXIDE_EVENTS_TRIES', 1),
            'backoff' => env('OXIDE_EVENTS_BACKOFF', '5,30,120'),
        ],

        /*
         * Events with no handler and no listener:
         * - 'ack': drop them silently (default).
         * - 'log': drop them and log a warning.
         * - 'reject': log a warning and send them to the queue's dead-letter exchange.
         * A wildcard listener such as Event::listen('*') counts as a listener for every event.
         */
        'unhandled' => env('OXIDE_EVENTS_UNHANDLED', 'ack'),

        /**
         * Explicit routing table:
         *   'order.created' => App\Amqp\Handlers\HandleOrderCreated::class,
         *   'billing.*'     => 'App\Amqp\Handlers\BillingHandler@handle',
         */
        'handlers' => [],

        /**
         * Classes annotated with #[OxidePhp\Laravel\Amqp\Attributes\Consume(...)].
         */
        'consumers' => [],

        /**
         * Classes with #[OxidePhp\Laravel\Events\Attributes\Event] that this service publishes.
         * `oxide:events:export` writes them to the contract file, and `oxide:events:check` compares
         * them with it. Once the list has entries, publishing a class that is not in it throws
         * outside production.
         */
        'events' => [],

        // Null uses `oxide-events.json` in the project root.
        'contract' => null,
    ],

    /*
    |--------------------------------------------------------------------------
    | Transactional Outbox & Inbox
    |--------------------------------------------------------------------------
    |
    | Publish and run the `oxide-migrations` first.
    |
    | Outbox: an event published inside a transaction on `connection` is stored
    | with it and sent after the commit, so it is published if and only if the
    | change was saved. Keep `php artisan oxide:outbox:work` running to send the
    | events that could not be sent right away. Set `send_after_commit` to false
    | to leave all sending to that command. Queued jobs do not use the outbox.
    |
    | Inbox: records the events that #[Consume(idempotent: true)] handlers have
    | processed, on the same connection.
    |
    */
    'outbox' => [
        'enabled' => (bool) env('OXIDE_OUTBOX', false),
        'connection' => env('OXIDE_OUTBOX_CONNECTION'),
        'table' => 'oxide_outbox',
        'send_after_commit' => (bool) env('OXIDE_OUTBOX_SEND_AFTER_COMMIT', true),
    ],

    'inbox' => [
        'table' => 'oxide_inbox',
    ],

    /*
    |--------------------------------------------------------------------------
    | RabbitMQ Management API
    |--------------------------------------------------------------------------
    |
    | Used by `oxide:dlq:*` and `oxide:topology`. By default they take the host, user and
    | vhost from `OXIDE_AMQP_URL` and use port 15672 over HTTP (15671 over HTTPS
    | for `amqps://`). The user needs the `management` tag.
    |
    */
    'management' => [
        'amqp_url' => env('OXIDE_AMQP_URL'),
        'url' => env('OXIDE_RABBITMQ_API_URL'),
        'user' => env('OXIDE_RABBITMQ_API_USER'),
        'password' => env('OXIDE_RABBITMQ_API_PASSWORD'),
    ],

    /*
    |--------------------------------------------------------------------------
    | Distributed Trace Context Propagation
    |--------------------------------------------------------------------------
    |
    | Automatically carries W3C `traceparent`, `tracestate`, and `X-Request-Id`
    | across HTTP ingress, Laravel Context/logs, outbound AMQP publishes, and
    | incoming AMQP deliveries.
    |
    */
    'tracing' => [
        'enabled' => (bool) env('OXIDE_TRACING_ENABLED', true),
        'request_id_header' => 'X-Request-Id',
        'traceparent_header' => 'traceparent',
        'tracestate_header' => 'tracestate',
        'sync_log_context' => true,
        'sync_laravel_context' => true,
    ],

    /*
    |--------------------------------------------------------------------------
    | Persistent Worker State Hygiene
    |--------------------------------------------------------------------------
    |
    | Controls per-request / per-delivery cleanup in OxidePHP's persistent ZTS
    | PHP workers to prevent cross-request or cross-tenant state leaks.
    |
    */
    'state' => [
        'flush_scoped_instances' => true,
        'flush_once' => true,
        'flush_auth_guards' => true,
        'flush_sessions' => true,
        'flush_queued_cookies' => true,
        'flush_view_state' => true,
        'flush_route_controllers' => true,
        'rollback_open_transactions' => true,
        'flush_log_context' => true,
        'flush_laravel_context' => true,
        'reset_locale' => true,
        'flush_hooks' => [],
    ],
];
