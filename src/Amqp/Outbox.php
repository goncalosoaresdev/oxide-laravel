<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Illuminate\Database\Connection;
use Illuminate\Database\DatabaseManager;
use Illuminate\Database\Query\Builder;
use Illuminate\Support\Str;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;
use stdClass;
use Throwable;

/**
 * Stores events in the same database transaction as the change they describe, and publishes them
 * after the commit. An event is deleted only after the broker confirmed it, so it can be published
 * twice but never lost.
 */
final class Outbox
{
    /** How long one sender owns an event. Longer than any publish attempt takes. */
    private const LEASE_SECONDS = 120;

    /** Stop a batch after this many failures in a row: the broker is probably down. */
    private const MAX_FAILURES_IN_A_ROW = 3;

    /**
     * @param  array<string, mixed>  $config  The `oxide.outbox` config section.
     */
    public function __construct(
        private readonly DatabaseManager $db,
        private readonly array $config = [],
    ) {}

    /** Whether an event published now must go through the outbox. */
    public function shouldStore(): bool
    {
        return (bool) ($this->config['enabled'] ?? false) && $this->connection()->transactionLevel() > 0;
    }

    /**
     * Store an event in the current transaction and send it once that commits.
     *
     * @param  array<string, mixed>  $options
     */
    public function store(AmqpTransport $transport, string $exchange, string $routingKey, string $body, array $options): void
    {
        // Database text columns take neither invalid UTF-8 nor NUL bytes.
        $encode = ! mb_check_encoding($body, 'UTF-8');
        $now = time();
        $sendAfterCommit = (bool) ($this->config['send_after_commit'] ?? true);
        $id = (int) $this->table()->insertGetId([
            'message' => json_encode([
                'exchange' => $exchange,
                'routing_key' => $routingKey,
                'body' => $encode ? base64_encode($body) : $body,
                'base64' => $encode,
                'options' => $options,
            ], JSON_THROW_ON_ERROR),
            // This process sends it right after the commit. The sender takes over if that fails.
            'available_at' => $sendAfterCommit ? $now + self::LEASE_SECONDS : $now,
            'created_at' => $now,
        ]);

        if ($sendAfterCommit) {
            $this->connection()->afterCommit(function () use ($transport, $id): void {
                try {
                    $row = $this->table()->find($id);
                    // After a long transaction the sender may have taken it over already.
                    if ($row instanceof stdClass && $this->claim($row)) {
                        $this->send($transport, $row);
                    }
                } catch (Throwable $e) {
                    // The change is committed and the event is stored: the request has succeeded.
                    report($e);
                }
            });
        }
    }

    /**
     * Publish stored events that are due.
     *
     * @return array{sent: int, failed: int}
     */
    public function sendDue(AmqpTransport $transport, int $limit = 100): array
    {
        $sent = 0;
        $failed = 0;
        $failuresInARow = 0;

        $rows = $this->table()->where('available_at', '<=', time())->orderBy('id')->limit($limit)->get();
        foreach ($rows as $row) {
            if (! $this->claim($row)) {
                continue;
            }

            if ($this->send($transport, $row)) {
                $sent++;
                $failuresInARow = 0;

                continue;
            }

            $failed++;
            if (++$failuresInARow >= self::MAX_FAILURES_IN_A_ROW) {
                break;
            }
        }

        return ['sent' => $sent, 'failed' => $failed];
    }

    /**
     * @return array{waiting: int, oldest_seconds: int, last_error: ?string}
     */
    public function status(): array
    {
        $oldest = $this->table()->min('created_at');

        return [
            'waiting' => $this->table()->count(),
            'oldest_seconds' => $oldest === null ? 0 : max(0, time() - (int) $oldest),
            'last_error' => $this->table()->whereNotNull('last_error')->orderByDesc('id')->value('last_error'),
        ];
    }

    /** Whoever moves `available_at` first owns the event, so several senders can run at once. */
    private function claim(stdClass $row): bool
    {
        return $this->table()
            ->where('id', $row->id)
            ->where('available_at', $row->available_at)
            // Always a new value, also right after the insert, or two claims could both succeed.
            ->update(['available_at' => max(time() + self::LEASE_SECONDS, (int) $row->available_at + 1)]) === 1;
    }

    private function send(AmqpTransport $transport, stdClass $row): bool
    {
        try {
            /** @var array{exchange: string, routing_key: string, body: string, base64: bool, options: array<string, mixed>} $message */
            $message = json_decode((string) $row->message, true, flags: JSON_THROW_ON_ERROR);
            $transport->publish(
                $message['exchange'],
                $message['routing_key'],
                $message['base64'] ? (string) base64_decode($message['body']) : $message['body'],
                // The row is deleted after this, so the broker must have stored the event.
                ['confirm' => true] + $message['options'],
            );
        } catch (AmqpPublishException|\JsonException $e) {
            report($e);
            $attempts = (int) $row->attempts + 1;
            $this->table()->where('id', $row->id)->update([
                'attempts' => $attempts,
                'last_error' => Str::limit($e->getMessage(), 1000),
                'available_at' => time() + min(300, 5 * 2 ** min($attempts - 1, 6)),
            ]);

            return false;
        }

        $this->table()->where('id', $row->id)->delete();

        return true;
    }

    private function table(): Builder
    {
        return $this->connection()->table((string) ($this->config['table'] ?? 'oxide_outbox'));
    }

    private function connection(): Connection
    {
        return $this->db->connection($this->config['connection'] ?? null);
    }
}
