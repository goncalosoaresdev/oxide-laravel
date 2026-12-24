<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use Illuminate\Support\Sleep;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Outbox;
use OxidePhp\Laravel\Runtime\MetricsServer;

final class OutboxWorkCommand extends Command
{
    protected $signature = 'oxide:outbox:work
        {--once : Send what is due and exit, for use in the scheduler}
        {--batch=100 : How many events to load at a time}
        {--sleep=1 : Seconds to wait when there is nothing to send}
        {--listen= : Serve Prometheus metrics on this address, for example 0.0.0.0:9090}';

    protected $description = 'Publish events that are still waiting in the outbox';

    private bool $stop = false;

    public function handle(Outbox $outbox, AmqpTransport $transport): int
    {
        if (! $transport->isAvailable()) {
            $this->error('oxide_amqp_publish() is not available. Run this in an OxidePHP image that supports publishing from the php CLI.');

            return self::FAILURE;
        }

        $this->trap(static fn (): array => [SIGTERM, SIGINT], function (): void {
            $this->stop = true;
        });

        $sentTotal = $failedTotal = 0;
        $listen = $this->option('listen');
        $server = ! is_string($listen) || $listen === '' ? null : new MetricsServer($listen, static function () use ($outbox, &$sentTotal, &$failedTotal): string {
            $status = $outbox->status();

            return "# TYPE oxide_outbox_waiting gauge\noxide_outbox_waiting {$status['waiting']}\n"
                ."# TYPE oxide_outbox_oldest_seconds gauge\noxide_outbox_oldest_seconds {$status['oldest_seconds']}\n"
                ."# TYPE oxide_outbox_sent_total counter\noxide_outbox_sent_total {$sentTotal}\n"
                ."# TYPE oxide_outbox_failed_total counter\noxide_outbox_failed_total {$failedTotal}\n";
        });

        $batch = max(1, (int) $this->option('batch'));
        do {
            ['sent' => $sent, 'failed' => $failed] = $outbox->sendDue($transport, $batch);
            $sentTotal += $sent;
            $failedTotal += $failed;
            if ($sent + $failed > 0) {
                $this->line("Sent {$sent} event(s), {$failed} failed.");
            }
            if ($sent > 0 && $failed === 0) {
                $server?->serve();

                continue;
            }
            if ($this->option('once')) {
                return $failed === 0 ? self::SUCCESS : self::FAILURE;
            }
            $sleep = max(1, (int) $this->option('sleep'));
            $server === null ? Sleep::for($sleep)->seconds() : $server->serve($sleep);
        } while (! $this->stop);

        return self::SUCCESS;
    }
}
