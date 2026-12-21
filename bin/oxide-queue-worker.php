<?php

declare(strict_types=1);

/**
 * OxidePHP Native Laravel Queue & AMQP Event Worker.
 *
 * Drop-in replacement for `php artisan queue:work` powered by OxidePHP's
 * Rust/Tokio AMQP consumer runtime (`OXIDE_MODE=amqp`):
 *   - Boots Laravel once per ZTS worker thread
 *   - Runs standard Laravel `ShouldQueue` jobs (retries, backoff, `failed_jobs`, events)
 *   - Routes domain events via `config/oxide.php` or `#[Consume]` attributes
 *   - Restores W3C `traceparent` / `X-Request-Id` into Laravel Context & logs
 *   - Flushes per-delivery container/auth/DB/Context/log state in `finally`
 *
 * Usage:
 *   OXIDE_MODE=amqp \
 *   OXIDE_SCRIPT=/var/www/app/vendor/oxidephp/laravel/bin/oxide-queue-worker.php \
 *   OXIDE_AMQP_URL="amqp://user:pass@rabbitmq:5672/%2f" \
 *   OXIDE_AMQP_QUEUE="default" \
 *   oxidephp
 */

use Illuminate\Container\Container;
use Illuminate\Contracts\Console\Kernel as ConsoleKernel;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Facade;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
require $appDir.'/vendor/autoload.php';

/** @var Application $app */
$app = require $appDir.'/bootstrap/app.php';

/** @var ConsoleKernel $consoleKernel */
$consoleKernel = $app->make(ConsoleKernel::class);
$consoleKernel->bootstrap();

// Static per ZTS worker thread — bind once at boot instead of per delivery
Container::setInstance($app);
Facade::setFacadeApplication($app);

/** @var DeliveryDispatcher $dispatcher */
$dispatcher = $app->make(DeliveryDispatcher::class);

while (oxide_handle_amqp_delivery([$dispatcher, 'handle'])) {
    // Persistent worker loop; exits cleanly on SIGTERM or memory/request recycle
}
