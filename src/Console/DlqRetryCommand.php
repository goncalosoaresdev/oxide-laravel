<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use Illuminate\Support\Sleep;
use Illuminate\Support\Str;
use OxidePhp\Laravel\Amqp\DeadLetter;
use OxidePhp\Laravel\Amqp\ManagementApi;
use RuntimeException;

final class DlqRetryCommand extends Command
{
    protected $signature = 'oxide:dlq:retry
        {queue : The dead-letter queue}
        {--limit=100 : How many messages to retry, oldest first}
        {--to= : Send them to this queue instead of the one each message failed in}';

    protected $description = 'Send messages from a RabbitMQ dead-letter queue back to the queue they failed in';

    public function handle(ManagementApi $api): int
    {
        $queue = (string) $this->input->getArgument('queue');
        $limit = max(1, (int) $this->option('limit'));
        $run = (string) Str::uuid7();

        if ((int) ($api->queue($queue)['consumers'] ?? 0) > 0) {
            $this->error("Queue [{$queue}] has active consumers. Stop them first, or both would process the messages.");

            return self::FAILURE;
        }

        // Send copies first and remove the originals after: a crash in between leaves duplicates,
        // not lost messages.
        $sent = [];
        $retried = 0;
        $failure = null;
        foreach ($api->get($queue, $limit) as $message) {
            try {
                $this->sendBack($api, $queue, $message, $run);
            } catch (RuntimeException $e) {
                $failure = $e;
                break;
            }
            $sent[] = $message->fingerprint();
            $retried++;
        }

        // Reading puts messages back asynchronously and not always in the same place, so match each
        // removed message instead of trusting the order.
        for ($emptyReads = 0; $sent !== [] && $emptyReads < 50;) {
            $removed = $api->get($queue, count($sent), remove: true);
            if ($removed === []) {
                $emptyReads++;
                Sleep::for(100)->milliseconds();
            }
            foreach ($removed as $message) {
                $index = array_search($message->fingerprint(), $sent, true);
                if ($index !== false) {
                    unset($sent[$index]);

                    continue;
                }
                // Not one of ours, but it is out of the queue now, so it has to go somewhere.
                try {
                    $this->sendBack($api, $queue, $message, $run);
                    $retried++;
                } catch (RuntimeException $e) {
                    $api->publishToQueue($queue, $message->body, $message->properties);
                    $failure ??= $e;
                }
            }
        }

        $this->info("Retried {$retried} message(s).");
        if ($sent !== []) {
            $this->warn(count($sent)." of them could not be removed from [{$queue}] and may run twice.");
        }
        if ($failure !== null) {
            $this->error($failure->getMessage());
        }

        return $failure === null && $sent === [] ? self::SUCCESS : self::FAILURE;
    }

    private function sendBack(ManagementApi $api, string $queue, DeadLetter $message, string $run): void
    {
        $target = (string) $this->input->getOption('to') ?: $message->originQueue();
        if ($target === '' || $target === $queue) {
            throw new RuntimeException(sprintf(
                'Cannot tell which queue message [%s] failed in. Pass it with --to.',
                $message->property('message_id'),
            ));
        }

        $api->publishToQueue($target, $message->body, $message->retryProperties($run));
    }
}
