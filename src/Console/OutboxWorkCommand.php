<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use Illuminate\Support\Sleep;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Outbox;

final class OutboxWorkCommand extends Command
{
    protected $signature = 'oxide:outbox:work
        {--once : Send what is due and exit, for use in the scheduler}
        {--batch=100 : How many events to load at a time}
        {--sleep=1 : Seconds to wait when there is nothing to send}';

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

        $batch = max(1, (int) $this->option('batch'));
        do {
            ['sent' => $sent, 'failed' => $failed] = $outbox->sendDue($transport, $batch);
            if ($sent + $failed > 0) {
                $this->line("Sent {$sent} event(s), {$failed} failed.");
            }
            if ($sent > 0 && $failed === 0) {
                continue;
            }
            if ($this->option('once')) {
                return $failed === 0 ? self::SUCCESS : self::FAILURE;
            }
            Sleep::for(max(1, (int) $this->option('sleep')))->seconds();
        } while (! $this->stop);

        return self::SUCCESS;
    }
}
