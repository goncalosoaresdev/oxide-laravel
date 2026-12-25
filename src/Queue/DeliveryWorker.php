<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Queue;

use Illuminate\Queue\Worker;
use Illuminate\Queue\WorkerOptions;

/**
 * Laravel's own queue worker, for jobs that the runtime delivers one by one instead of a loop that polls
 * for them. Retries, limits, events and the reporting of exceptions are therefore the same as with
 * `php artisan queue:work`.
 */
class DeliveryWorker extends Worker
{
    public function run(OxideJob $job): void
    {
        $this->runJob($job, $job->getConnectionName(), new WorkerOptions(maxTries: 1));
    }

    /**
     * RabbitMQ delivers a job again when a worker stops before it is done. A job that sets no limit of its
     * own still runs then, and after it released itself. `queue:work` would fail it without running it.
     *
     * @param  string  $connectionName
     * @param  \Illuminate\Contracts\Queue\Job  $job
     * @param  int  $maxTries
     */
    protected function markJobAsFailedIfAlreadyExceedsMaxAttempts($connectionName, $job, $maxTries): void
    {
        if ($job->maxTries() === null && $job->retryUntil() === null) {
            return;
        }

        parent::markJobAsFailedIfAlreadyExceedsMaxAttempts($connectionName, $job, $maxTries);
    }
}
