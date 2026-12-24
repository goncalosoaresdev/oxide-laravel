<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Illuminate\Http\Client\Request;
use Illuminate\Support\Facades\Http;

final class DlqCommandsTest extends TestCase
{
    /** @var list<array<string, mixed>> */
    private array $dlq = [];

    /** @var list<array<string, mixed>> */
    private array $published = [];

    private bool $routed = true;

    private int $consumers = 0;

    private int $reads = 0;

    protected function setUp(): void
    {
        parent::setUp();
        $this->app['config']->set('oxide.management', ['amqp_url' => 'amqp://app:p%40ss@rabbit:5672/my%2Fhost']);

        Http::preventStrayRequests();
        Http::fake(['http://rabbit:15672/api/*' => function (Request $request) {
            $this->assertSame('Basic '.base64_encode('app:p@ss'), $request->header('Authorization')[0]);
            $url = $request->url();
            $this->assertNotSame(['application/json'], $request->header('Accept'), 'RabbitMQ answers 406 to a purge that only accepts JSON.');

            if (str_ends_with($url, '/api/queues/my%2Fhost/events.dlq')) {
                return Http::response(['messages' => count($this->dlq), 'type' => 'quorum', 'consumers' => $this->consumers]);
            }
            if (str_ends_with($url, '/api/queues/my%2Fhost/events.dlq/get')) {
                $count = $request['count'];
                $batch = array_slice($this->dlq, 0, $count);
                $this->dlq = array_slice($this->dlq, $count);
                if ($request['ackmode'] === 'ack_requeue_true') {
                    // Quorum queues can put messages back behind the others.
                    array_push($this->dlq, ...$batch);
                }
                foreach ($batch as &$message) {
                    $message['properties']['headers']['x-delivery-count'] = $this->reads++;
                }

                return Http::response($batch);
            }
            if (str_ends_with($url, '/api/exchanges/my%2Fhost/amq.default/publish')) {
                $this->published[] = $request->data();

                return Http::response(['routed' => $this->routed]);
            }
            if ($request->method() === 'DELETE' && str_ends_with($url, '/events.dlq/contents')) {
                $this->dlq = [];

                return Http::response(null, 204);
            }

            return Http::response(['error' => 'not_found'], 404);
        }]);
    }

    public function test_list_shows_where_messages_failed_without_removing_them(): void
    {
        $this->dlq = [$this->deadEvent('m1')];

        $this->artisan('oxide:dlq:list', ['queue' => 'events.dlq', '--force' => true, '--payload' => true])
            ->expectsTable(
                ['Message ID', 'Event', 'From queue', 'Reason', 'Tries', 'Failed at'],
                [['m1', 'order.paid', 'billing.events', 'rejected', '3', '2026-12-24 10:00:00']],
            )
            ->expectsOutputToContain('{"id":"m1"}')
            ->assertSuccessful();

        $this->assertCount(1, $this->dlq);
    }

    public function test_retry_sends_messages_back_to_the_queue_they_failed_in(): void
    {
        $this->dlq = [$this->deadEvent('m1'), $this->deadEvent('m2')];

        $this->artisan('oxide:dlq:retry', ['queue' => 'events.dlq'])
            ->expectsOutputToContain('Retried 2 message(s).')
            ->assertSuccessful();

        $this->assertSame([], $this->dlq);
        $this->assertCount(2, $this->published);

        $sent = json_decode((string) json_encode($this->published[0]), true);
        $this->assertSame('billing.events', $sent['routing_key']);
        $this->assertSame('{"id":"m1"}', base64_decode($sent['payload']));
        $this->assertSame('m1', $sent['properties']['message_id']);
        $this->assertArrayNotHasKey('user_id', $sent['properties']);

        $headers = $sent['properties']['headers'];
        $this->assertSame('1', $headers['x-oxide-attempts']);
        $this->assertSame('order.paid', $headers['x-oxide-original-routing-key']);
        $this->assertSame('domain.events', $headers['x-oxide-original-exchange']);
        $this->assertArrayNotHasKey('x-death', $headers);
        $this->assertArrayNotHasKey('x-delivery-count', $headers);
    }

    public function test_retry_keeps_the_message_when_its_queue_is_gone(): void
    {
        $this->routed = false;
        $this->dlq = [$this->deadEvent('m1')];

        $this->artisan('oxide:dlq:retry', ['queue' => 'events.dlq'])
            ->expectsOutputToContain('Queue [billing.events] does not exist')
            ->assertFailed();

        $this->assertCount(1, $this->dlq);
    }

    public function test_retry_does_not_depend_on_the_queue_order(): void
    {
        $this->dlq = [$this->deadEvent('m1'), $this->deadEvent('m2'), $this->deadEvent('m3')];

        // m3 is removed while looking for m1 and m2, so it is retried too instead of being lost.
        $this->artisan('oxide:dlq:retry', ['queue' => 'events.dlq', '--limit' => 2])
            ->expectsOutputToContain('Retried 3 message(s).')
            ->assertSuccessful();

        $ids = array_map(static fn (array $m): string => ((array) $m['properties'])['message_id'], $this->published);
        sort($ids);
        $this->assertSame(['m1', 'm2', 'm3'], $ids);
        $this->assertSame([], $this->dlq);
    }

    public function test_retry_needs_a_target_when_the_origin_is_unknown(): void
    {
        $message = $this->deadEvent('m1');
        unset($message['properties']['headers']['x-death']);
        $this->dlq = [$message];

        $this->artisan('oxide:dlq:retry', ['queue' => 'events.dlq'])->assertFailed();
        $this->assertCount(1, $this->dlq);

        $this->artisan('oxide:dlq:retry', ['queue' => 'events.dlq', '--to' => 'other'])->assertSuccessful();
        $this->assertSame('other', $this->published[0]['routing_key']);
    }

    public function test_retry_refuses_a_queue_with_consumers(): void
    {
        $this->consumers = 1;
        $this->dlq = [$this->deadEvent('m1')];

        $this->artisan('oxide:dlq:retry', ['queue' => 'events.dlq'])->assertFailed();
        $this->assertSame([], $this->published);
    }

    public function test_purge_asks_first(): void
    {
        $this->dlq = [$this->deadEvent('m1')];
        $question = 'Permanently delete about 1 message(s) from [events.dlq]?';

        $this->artisan('oxide:dlq:purge', ['queue' => 'events.dlq'])->expectsConfirmation($question, 'no')->assertFailed();
        $this->assertCount(1, $this->dlq);

        $this->artisan('oxide:dlq:purge', ['queue' => 'events.dlq'])->expectsConfirmation($question, 'yes')->assertSuccessful();
        $this->assertSame([], $this->dlq);
    }

    /**
     * An event that waited in a retry delay queue before its last try failed.
     *
     * @return array<string, mixed>
     */
    private function deadEvent(string $id): array
    {
        return [
            'payload' => base64_encode("{\"id\":\"{$id}\"}"),
            'payload_encoding' => 'base64',
            'routing_key' => 'billing.events',
            'properties' => [
                'message_id' => $id,
                'user_id' => 'orders',
                'headers' => [
                    'x-oxide-attempts' => '3',
                    'x-oxide-original-exchange' => 'domain.events',
                    'x-oxide-original-routing-key' => 'order.paid',
                    'x-death' => [
                        ['reason' => 'expired', 'queue' => 'billing.events.delayed.5000', 'exchange' => '', 'routing-keys' => ['billing.events.delayed.5000'], 'time' => 1798106395],
                        ['reason' => 'rejected', 'queue' => 'billing.events', 'exchange' => '', 'routing-keys' => ['billing.events'], 'time' => 1798106400],
                    ],
                ],
            ],
        ];
    }
}
