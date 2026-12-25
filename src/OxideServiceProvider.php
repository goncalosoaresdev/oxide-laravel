<?php

declare(strict_types=1);

namespace OxidePhp\Laravel;

use Illuminate\Container\Container;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Http\Client\Factory as HttpFactory;
use Illuminate\Queue\QueueManager;
use Illuminate\Support\ServiceProvider;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Amqp\Inbox;
use OxidePhp\Laravel\Amqp\ManagementApi;
use OxidePhp\Laravel\Amqp\NativeOxideAmqpTransport;
use OxidePhp\Laravel\Amqp\Outbox;
use OxidePhp\Laravel\Amqp\OxideAmqp;
use OxidePhp\Laravel\Console\DlqListCommand;
use OxidePhp\Laravel\Console\DlqPurgeCommand;
use OxidePhp\Laravel\Console\DlqRetryCommand;
use OxidePhp\Laravel\Console\EventsCheckCommand;
use OxidePhp\Laravel\Console\EventsCommand;
use OxidePhp\Laravel\Console\EventsExportCommand;
use OxidePhp\Laravel\Console\InboxPruneCommand;
use OxidePhp\Laravel\Console\OutboxStatusCommand;
use OxidePhp\Laravel\Console\OutboxWorkCommand;
use OxidePhp\Laravel\Console\TopologyCommand;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Queue\DeliveryWorker;
use OxidePhp\Laravel\Queue\OxideQueueConnector;
use OxidePhp\Laravel\Runtime\StateResetter;
use OxidePhp\Laravel\Runtime\TraceContext;
use OxidePhp\Laravel\Runtime\TraceValues;

class OxideServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/oxide.php', 'oxide');

        $this->app->singleton(AmqpTransport::class, static fn (): AmqpTransport => new NativeOxideAmqpTransport());

        $this->app->scoped(TraceValues::class);

        $this->app->singleton(TraceContext::class, static function (Application $app): TraceContext {
            /** @var array<string, mixed> $tracingConfig */
            $tracingConfig = (array) $app->make('config')->get('oxide.tracing', []);

            return new TraceContext($app, $tracingConfig);
        });

        $this->app->singleton(EventRegistry::class, static function (Application $app): EventRegistry {
            $registry = new EventRegistry();
            $config = $app->make('config');

            /** @var array<string, callable|string> $handlers */
            $handlers = (array) $config->get('oxide.amqp.handlers', []);
            foreach ($handlers as $pattern => $handler) {
                $registry->on((string) $pattern, $handler);
            }

            /** @var list<class-string> $consumers */
            $consumers = (array) $config->get('oxide.amqp.consumers', []);
            foreach ($consumers as $consumerClass) {
                $registry->registerConsumer($consumerClass);
            }

            return $registry;
        });

        $this->app->singleton(StateResetter::class, static function (Application $app): StateResetter {
            /** @var array<string, mixed> $stateConfig */
            $stateConfig = (array) $app->make('config')->get('oxide.state', []);

            return new StateResetter($app, $app->make(TraceContext::class), $stateConfig);
        });

        $this->app->singleton(OxideAmqp::class, static function (Application $app): OxideAmqp {
            $config = $app->make('config');
            /** @var array<string, mixed> $amqpConfig */
            $amqpConfig = (array) $config->get('oxide.amqp', []);
            $amqpConfig['check_events'] = ! $app->environment('production');
            $amqpConfig['service_name'] = (string) $config->get('oxide.service_name', 'laravel');

            return new OxideAmqp(
                transport: $app->make(AmqpTransport::class),
                traceContext: $app->make(TraceContext::class),
                config: $amqpConfig,
                outbox: $config->get('oxide.outbox.enabled') ? $app->make(Outbox::class) : null,
            );
        });

        $this->app->bind(Outbox::class, static fn (Application $app): Outbox => new Outbox(
            $app->make('db'),
            (array) $app->make('config')->get('oxide.outbox', []),
        ));

        $this->app->bind(Inbox::class, static fn (Application $app): Inbox => new Inbox(
            $app->make('db'),
            ['connection' => $app->make('config')->get('oxide.outbox.connection')]
                + (array) $app->make('config')->get('oxide.inbox', []),
        ));

        $this->app->bind(ManagementApi::class, static fn (Application $app): ManagementApi => ManagementApi::fromConfig(
            $app->make(HttpFactory::class),
            (array) $app->make('config')->get('oxide.management', []),
        ));

        // One per job, so that Event::fake() and Exceptions::fake() work at any point of a test
        $this->app->bind(DeliveryWorker::class, static fn (Application $app): DeliveryWorker => (new DeliveryWorker(
            $app->make('queue'),
            $app->make('events'),
            $app->make(ExceptionHandler::class),
            static fn (): bool => $app->isDownForMaintenance(),
        ))->setCache($app->make('cache.store')));

        $this->app->singleton(DeliveryDispatcher::class, static function (Application $app): DeliveryDispatcher {
            $config = $app->make('config');
            $connectionName = (string) $config->get('oxide.queue.connection', 'oxide_amqp');
            $fallback = getenv('OXIDE_AMQP_HANDLER');

            return new DeliveryDispatcher(
                container: $app instanceof Container ? $app : Container::getInstance(),
                queueManager: $app->make('queue'),
                eventRegistry: $app->make(EventRegistry::class),
                traceContext: $app->make(TraceContext::class),
                stateResetter: $app->make(StateResetter::class),
                connectionName: $connectionName,
                fallbackHandler: is_string($fallback) && trim($fallback) !== '' ? trim($fallback) : null,
                amqp: $app->make(OxideAmqp::class),
                eventConfig: (array) $config->get('oxide.amqp', []),
            );
        });

        $this->callAfterResolving('queue', function (QueueManager $manager): void {
            $manager->addConnector('oxide_amqp', function (): OxideQueueConnector {
                $config = $this->app->make('config');
                /** @var array<string, mixed> $defaults */
                $defaults = (array) $config->get('oxide.queue', []);
                $defaults['service_name'] = (string) $config->get('oxide.service_name', 'laravel');

                return new OxideQueueConnector(
                    transport: $this->app->make(AmqpTransport::class),
                    traceContext: $this->app->make(TraceContext::class),
                    defaults: $defaults,
                );
            });
        });
    }

    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->commands([
                DlqListCommand::class,
                DlqRetryCommand::class,
                DlqPurgeCommand::class,
                EventsCommand::class,
                EventsCheckCommand::class,
                EventsExportCommand::class,
                InboxPruneCommand::class,
                OutboxStatusCommand::class,
                OutboxWorkCommand::class,
                TopologyCommand::class,
            ]);

            $this->publishes([
                __DIR__.'/../config/oxide.php' => $this->app->configPath('oxide.php'),
            ], 'oxide-config');

            $this->publishesMigrations([
                __DIR__.'/../database/migrations' => $this->app->databasePath('migrations'),
            ], 'oxide-migrations');
        }
    }
}
