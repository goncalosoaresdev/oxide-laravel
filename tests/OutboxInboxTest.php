<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use OxidePhp\Laravel\Amqp\Contracts\AmqpTransport;
use OxidePhp\Laravel\Amqp\Disposition;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Amqp\Outbox;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Tests\Fixtures\InvoiceConsumer;
use OxidePhp\Laravel\Tests\Fixtures\RecordingTransport;
use RuntimeException;

final class OutboxInboxTest extends TestCase
{
    private RecordingTransport $broker;

    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);
        $app['config']->set('database.default', 'testing');
        $app['config']->set('database.connections.testing', ['driver' => 'sqlite', 'database' => ':memory:']);
        $app['config']->set('oxide.outbox.enabled', true);
        $this->broker = new RecordingTransport();
        $app->instance(AmqpTransport::class, $this->broker);
    }

    protected function setUp(): void
    {
        parent::setUp();
        $this->loadMigrationsFrom(__DIR__.'/../database/migrations');
        Schema::create('invoices', static fn (Blueprint $table) => $table->string('name'));
        InvoiceConsumer::$fail = false;
        InvoiceConsumer::$result = null;
        $this->app->make(EventRegistry::class)->registerConsumer(InvoiceConsumer::class);
    }

    public function test_an_event_is_sent_after_the_commit_and_not_before(): void
    {
        DB::transaction(function (): void {
            Oxide::publish('order.created', ['id' => 1], options: ['headers' => ['a' => 'b']]);
            $this->assertSame([], $this->broker->messages);
            $this->assertDatabaseCount('oxide_outbox', 1);
        });

        $this->assertCount(1, $this->broker->messages);
        $message = $this->broker->messages[0];
        $this->assertSame('domain.events', $message['exchange']);
        $this->assertSame('{"id":1}', $message['body']);
        $this->assertSame('b', $message['options']['headers']['a']);
        $this->assertNotEmpty($message['options']['message_id']);
        $this->assertDatabaseCount('oxide_outbox', 0);
    }

    public function test_a_rolled_back_event_is_never_sent(): void
    {
        try {
            DB::transaction(function (): void {
                Oxide::publish('order.created', []);
                throw new RuntimeException('rollback');
            });
        } catch (RuntimeException) {
        }

        $this->artisan('oxide:outbox:work', ['--once' => true])->assertSuccessful();
        $this->assertSame([], $this->broker->messages);
    }

    public function test_events_outside_a_transaction_are_sent_at_once(): void
    {
        Oxide::publish('order.created', []);

        $this->assertCount(1, $this->broker->messages);
        $this->assertDatabaseCount('oxide_outbox', 0);
    }

    public function test_the_request_succeeds_when_the_broker_is_down_and_the_sender_catches_up(): void
    {
        $this->broker->down = true;
        $body = "binary \xff\x00";
        DB::transaction(static fn () => Oxide::publish('order.created', $body, options: ['message_id' => 'm1']));
        $this->assertDatabaseHas('oxide_outbox', ['attempts' => 1, 'last_error' => 'broker is down']);

        $this->broker->down = false;
        DB::table('oxide_outbox')->update(['available_at' => time() - 1, 'created_at' => time() - 100]);
        $this->artisan('oxide:outbox:status', ['--max-age' => 60])->assertFailed();
        $this->artisan('oxide:outbox:work', ['--once' => true])->assertSuccessful();

        $this->assertSame($body, $this->broker->messages[0]['body']);
        $this->assertSame('m1', $this->broker->messages[0]['options']['message_id']);
        $this->assertDatabaseCount('oxide_outbox', 0);
        $this->artisan('oxide:outbox:status', ['--max-age' => 60])->assertSuccessful();
    }

    public function test_two_senders_do_not_send_the_same_event(): void
    {
        $this->storeForSender(3);
        $outbox = $this->app->make(Outbox::class);
        $other = null;
        $this->broker->onPublish = function () use ($outbox, &$other): void {
            $this->broker->onPublish = null;
            $other = $outbox->sendDue($this->broker);
        };

        $result = $outbox->sendDue($this->broker);

        $this->assertSame(2, $other['sent']);
        $this->assertSame(1, $result['sent']);
        $this->assertCount(3, $this->broker->messages);
    }

    public function test_the_sender_stops_early_when_the_broker_is_down(): void
    {
        $this->storeForSender(10);
        $this->broker->down = true;

        $this->artisan('oxide:outbox:work', ['--once' => true])->assertFailed();

        $this->assertSame(3, $this->broker->tries);
        $this->assertDatabaseCount('oxide_outbox', 10);
    }

    public function test_fake_records_events_inside_a_transaction(): void
    {
        $fake = Oxide::fake();
        DB::beginTransaction();
        Oxide::publish('order.created', []);
        $fake->assertPublished('order.created');
        DB::rollBack();
    }

    public function test_an_idempotent_handler_processes_an_event_once(): void
    {
        $this->assertSame('ack', $this->deliver('m1'));
        $this->assertSame('ack', $this->deliver('m1'));
        $this->assertDatabaseCount('invoices', 1);

        $this->assertSame('ack', $this->deliver('m2'));
        $this->assertSame('ack', $this->deliver('m1', ['app_id' => 'another-service']));
        $this->assertDatabaseCount('invoices', 3);
        $this->assertCount(3, $this->broker->messages);
    }

    public function test_a_failed_idempotent_handler_leaves_nothing_behind_and_can_run_again(): void
    {
        InvoiceConsumer::$fail = true;
        $this->assertSame('ack', $this->deliver('m1'));

        $this->assertDatabaseCount('invoices', 0);
        $this->assertDatabaseCount('oxide_inbox', 0);
        // Only the retry was published. The invoice.created event was rolled back.
        $this->assertCount(1, $this->broker->messages);
        $this->assertSame('orders.events', $this->broker->messages[0]['routing_key']);

        InvoiceConsumer::$fail = false;
        $this->assertSame('ack', $this->deliver('m1'));
        $this->assertDatabaseCount('invoices', 1);
    }

    public function test_an_event_the_handler_hands_back_is_not_marked_as_processed(): void
    {
        InvoiceConsumer::$result = Disposition::Requeue;
        $this->assertSame('requeue', $this->deliver('m1'));
        $this->assertDatabaseCount('oxide_inbox', 0);
    }

    public function test_events_without_a_message_id_still_run(): void
    {
        $this->assertSame('ack', $this->deliver(''));
        $this->assertDatabaseCount('invoices', 1);
        $this->assertDatabaseCount('oxide_inbox', 0);
    }

    public function test_prune_deletes_only_old_records(): void
    {
        $this->deliver('old');
        DB::table('oxide_inbox')->update(['processed_at' => time() - 15 * 86400]);
        $this->deliver('new');

        $this->artisan('oxide:inbox:prune')->expectsOutputToContain('Deleted 1 record(s).')->assertSuccessful();
        $this->assertDatabaseCount('oxide_inbox', 1);
    }

    private function storeForSender(int $count): void
    {
        $this->app['config']->set('oxide.outbox.send_after_commit', false);
        DB::transaction(function () use ($count): void {
            for ($i = 0; $i < $count; $i++) {
                $this->app->make(Outbox::class)->store($this->broker, 'domain.events', "e{$i}", '{}', []);
            }
        });
    }

    /**
     * @param  array<string, mixed>  $overrides
     */
    private function deliver(string $messageId, array $overrides = []): mixed
    {
        return $this->app->make(DeliveryDispatcher::class)->handle($overrides + [
            'queue' => 'orders.events',
            'exchange' => 'domain.events',
            'routing_key' => 'order.created',
            'body' => '{}',
            'message_id' => $messageId,
        ]);
    }
}
