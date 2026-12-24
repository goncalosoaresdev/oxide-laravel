<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use Illuminate\Console\Command;
use Illuminate\Support\Carbon;
use OxidePhp\Laravel\Amqp\DeadLetter;
use OxidePhp\Laravel\Amqp\ManagementApi;

final class DlqListCommand extends Command
{
    protected $signature = 'oxide:dlq:list
        {queue : The dead-letter queue}
        {--limit=20 : How many messages to show}
        {--payload : Also print the message bodies}
        {--force : Read a quorum queue without asking}';

    protected $description = 'Show messages in a RabbitMQ dead-letter queue';

    public function handle(ManagementApi $api): int
    {
        $queue = (string) $this->input->getArgument('queue');
        $info = $api->queue($queue);
        $this->line(sprintf('Queue [%s] holds about %d message(s).', $queue, (int) ($info['messages'] ?? 0)));

        // Showing a message takes it and puts it back, which a quorum queue counts as a delivery.
        if (($info['type'] ?? '') === 'quorum' && ! $this->option('force') && ! $this->confirm(
            'This is a quorum queue. RabbitMQ counts every read and drops a message that reaches the delivery limit (20 by default in RabbitMQ 4). Read it?'
        )) {
            return self::SUCCESS;
        }

        $messages = $api->get($queue, max(1, (int) $this->option('limit')));
        if ($messages === []) {
            return self::SUCCESS;
        }

        $this->table(
            ['Message ID', 'Event', 'From queue', 'Reason', 'Tries', 'Failed at'],
            array_map(static function (DeadLetter $message): array {
                $time = $message->death()['time'] ?? null;

                return [
                    $message->property('message_id'),
                    $message->eventName(),
                    $message->originQueue(),
                    (string) ($message->death()['reason'] ?? ''),
                    $message->attempts(),
                    is_numeric($time) ? Carbon::createFromTimestamp((int) $time)->toDateTimeString() : '',
                ];
            }, $messages),
        );

        if ($this->option('payload')) {
            foreach ($messages as $message) {
                $this->line($message->property('message_id').': '.$message->body, null, 'quiet');
            }
        }

        return self::SUCCESS;
    }
}
