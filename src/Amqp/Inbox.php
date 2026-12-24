<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Closure;
use Illuminate\Database\ConnectionInterface;
use Illuminate\Database\DatabaseManager;
use Illuminate\Database\Query\Builder;

/**
 * Remembers which events were processed, in the same transaction as the handler's own changes, so
 * an event that arrives twice changes the database once.
 */
final readonly class Inbox
{
    /**
     * @param  array<string, mixed>  $config  The `oxide.inbox` config section.
     */
    public function __construct(
        private DatabaseManager $db,
        private array $config = [],
    ) {}

    /**
     * Run `$handler` unless this event was already processed. Returns null for a duplicate.
     *
     * @param  Closure(): (string|array<string, mixed>)  $handler
     * @return string|array<string, mixed>|null
     */
    public function once(Delivery $delivery, Closure $handler): string|array|null
    {
        $id = hash('sha256', serialize([$delivery->queue, $delivery->appId, $delivery->messageId]));

        return $this->connection()->transaction(function () use ($id, $handler): string|array|null {
            // A second consumer waits here until the first commits or rolls back.
            if ($this->table()->insertOrIgnore(['id' => $id, 'processed_at' => time()]) === 0) {
                return null;
            }

            $result = $handler();
            $action = is_array($result) ? ($result['action'] ?? null) : $result;
            if ($action !== Disposition::Ack->value) {
                // The event comes back or is dead-lettered, and must be able to run again.
                $this->table()->where('id', $id)->delete();
            }

            return $result;
        });
    }

    public function prune(int $olderThanSeconds): int
    {
        return $this->table()->where('processed_at', '<', time() - $olderThanSeconds)->delete();
    }

    private function table(): Builder
    {
        return $this->connection()->table((string) ($this->config['table'] ?? 'oxide_inbox'));
    }

    private function connection(): ConnectionInterface
    {
        return $this->db->connection($this->config['connection'] ?? null);
    }
}
