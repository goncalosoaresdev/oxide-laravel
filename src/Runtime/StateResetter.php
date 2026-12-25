<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Runtime;

use Closure;
use Illuminate\Container\Container;
use Illuminate\Contracts\Auth\Guard;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Database\Connection as DatabaseConnection;
use Illuminate\Log\Context\Repository as ContextRepository;
use Illuminate\Routing\CompiledRouteCollection;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Once;
use ReflectionFunction;
use Throwable;

/**
 * Resets per-request and per-delivery Laravel container state in persistent
 * OxidePHP ZTS PHP worker threads to prevent cross-request and cross-tenant leaks.
 */
final class StateResetter
{
    private readonly string $defaultLocale;

    /** @var list<callable(Application): void> */
    private array $hooks = [];

    /**
     * @param  array<string, mixed>  $config
     */
    public function __construct(
        private readonly Application $app,
        private readonly TraceContext $traceContext,
        private readonly array $config = [],
    ) {
        $this->defaultLocale = $app->getLocale();

        $configuredHooks = $config['flush_hooks'] ?? [];
        if (is_array($configuredHooks)) {
            foreach ($configuredHooks as $hook) {
                if (is_callable($hook)) {
                    $this->hooks[] = $hook;
                }
            }
        }
    }

    /**
     * Register an additional callback invoked after every request/delivery.
     *
     * @param  callable(Application): void  $hook
     */
    public function addHook(callable $hook): self
    {
        $this->hooks[] = $hook;

        return $this;
    }

    public function flush(): void
    {
        // Flush Context BEFORE forgetScopedInstances() because ContextRepository is scoped,
        // and clear the Facade cache so Context::get() never reads a stale pre-flush instance.
        if ($this->enabled('flush_laravel_context')) {
            if ($this->app->resolved(ContextRepository::class)) {
                /** @var ContextRepository $context */
                $context = $this->app->make(ContextRepository::class);
                $context->flush();
            }
            Facade::clearResolvedInstance(ContextRepository::class);
        }

        if ($this->enabled('flush_scoped_instances') && $this->app instanceof Container) {
            $this->app->forgetScopedInstances();
            // Facades keep the object they resolved, which may be one of the scoped instances just dropped.
            // Clear all of them: a facade can use an alias, so its name need not match the binding.
            Facade::clearResolvedInstances();
        }

        if ($this->enabled('flush_once')) {
            Once::flush(); // values that once() remembers for a static method, a function or a singleton
        }

        if ($this->enabled('flush_auth_guards') && $this->app->resolved('auth')) {
            $auth = $this->app->make('auth');
            if (is_object($auth) && method_exists($auth, 'forgetGuards')) {
                $auth->forgetGuards();
            }
            $this->dropGuardReferences();
        }

        if ($this->enabled('flush_sessions') && $this->app->resolved('session')) {
            $session = $this->app->make('session');
            if (is_object($session) && method_exists($session, 'getDrivers')) {
                foreach ($session->getDrivers() as $store) {
                    if (is_object($store) && method_exists($store, 'flush')) {
                        $store->flush();
                    }
                    if (is_object($store) && method_exists($store, 'setId')) {
                        $store->setId(null);
                    }
                }
            }
        }

        if ($this->enabled('flush_queued_cookies') && $this->app->resolved('cookie')) {
            $cookie = $this->app->make('cookie');
            if (is_object($cookie) && method_exists($cookie, 'flushQueuedCookies')) {
                $cookie->flushQueuedCookies();
            }
        }

        if ($this->enabled('flush_view_state') && $this->app->resolved('view')) {
            $view = $this->app->make('view');
            if (is_object($view) && method_exists($view, 'flushState')) {
                $view->flushState();
            }
        }

        if ($this->enabled('flush_route_controllers') && $this->app->resolved('router')) {
            $router = $this->app->make('router');
            if (is_object($router)) {
                if (method_exists($router, 'current')) {
                    $currentRoute = $router->current();
                    if (is_object($currentRoute) && method_exists($currentRoute, 'flushController')) {
                        $currentRoute->flushController();
                    }
                }

                if (method_exists($router, 'getRoutes')) {
                    $routes = $router->getRoutes();
                    if (is_object($routes) && ! ($routes instanceof CompiledRouteCollection) && method_exists($routes, 'getRoutes')) {
                        foreach ($routes->getRoutes() as $route) {
                            if (is_object($route) && method_exists($route, 'flushController')) {
                                $route->flushController();
                            }
                        }
                    }
                }
            }
        }

        if ($this->app->resolved('db')) {
            $db = $this->app->make('db');
            if (is_object($db) && method_exists($db, 'getConnections')) {
                foreach ($db->getConnections() as $connection) {
                    if ($connection instanceof DatabaseConnection) {
                        // DB::whenQueryingForLongerThan() counts per delivery, as in Laravel's queue worker
                        $connection->resetTotalQueryDuration();
                        $connection->allowQueryDurationHandlersToRunAgain();
                        while ($this->enabled('rollback_open_transactions') && $connection->transactionLevel() > 0) {
                            try {
                                $connection->rollBack();
                            } catch (Throwable) {
                                break;
                            }
                        }
                    }
                }
            }
        }

        if ($this->enabled('flush_log_context') && $this->app->resolved('log')) {
            $log = $this->app->make('log');
            if (is_object($log) && method_exists($log, 'withoutContext')) {
                $log->withoutContext();
            }
            if (is_object($log) && method_exists($log, 'flushSharedContext')) {
                $log->flushSharedContext();
            }
        }

        $this->traceContext->reset();

        if ($this->enabled('reset_locale') && $this->app->getLocale() !== $this->defaultLocale) {
            $this->app->setLocale($this->defaultLocale);
        }

        foreach ($this->hooks as $hook) {
            $hook($this->app);
        }
    }

    /**
     * Two more places keep the old guards, with their user: the instance behind the `Guard` contract, and callbacks
     * in the container that give each guard the new request.
     */
    private function dropGuardReferences(): void
    {
        $app = $this->app;
        if (! $app instanceof Container) {
            return;
        }

        $app->forgetInstance('auth.driver');
        Closure::bind(static function () use ($app): void {
            $app->reboundCallbacks['request'] = array_values(array_filter(
                $app->reboundCallbacks['request'] ?? [],
                static fn (Closure $callback): bool => ! ((new ReflectionFunction($callback))->getStaticVariables()['target'] ?? null) instanceof Guard,
            ));
        }, null, Container::class)();
    }

    private function enabled(string $key): bool
    {
        return (bool) ($this->config[$key] ?? true);
    }
}
