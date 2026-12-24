<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests;

use Carbon\CarbonImmutable;
use Illuminate\Support\Str;
use InvalidArgumentException;
use LogicException;
use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Events\EventContract;
use OxidePhp\Laravel\Events\EventSchema;
use OxidePhp\Laravel\Facades\Oxide;
use OxidePhp\Laravel\Queue\DeliveryDispatcher;
use OxidePhp\Laravel\Tests\Fixtures\Events\Currency;
use OxidePhp\Laravel\Tests\Fixtures\Events\Money;
use OxidePhp\Laravel\Tests\Fixtures\Events\OrderCreated;
use OxidePhp\Laravel\Tests\Fixtures\Events\OrderCreatedV2;
use OxidePhp\Laravel\Tests\Fixtures\TypedConsumer;
use PHPUnit\Framework\Attributes\DataProvider;

final class TypedEventTest extends TestCase
{
    private string $dir;

    protected function setUp(): void
    {
        parent::setUp();
        TypedConsumer::$received = [];
        $this->dir = sys_get_temp_dir().'/oxide-events-'.Str::random(8);
        mkdir($this->dir);
        $this->app['config']->set('oxide.amqp.contract', $this->dir.'/own.json');
    }

    protected function tearDown(): void
    {
        array_map(unlink(...), glob($this->dir.'/*') ?: []);
        rmdir($this->dir);
        parent::tearDown();
    }

    private function order(): OrderCreated
    {
        return new OrderCreated(42, new Money(1000, Currency::Eur), new CarbonImmutable('2026-01-02T03:04:05.678901+02:00'), tags: ['a']);
    }

    /**
     * @param  array<string, mixed>  $overrides
     */
    private function deliver(array $overrides = []): mixed
    {
        $fake = Oxide::fake();
        Oxide::publish($this->order());

        return $this->app->make(DeliveryDispatcher::class)->handle($this->deliveryFromPublished($fake->published()[0], $overrides));
    }

    public function test_an_event_object_arrives_as_an_equal_object(): void
    {
        $this->app->make(EventRegistry::class)->registerConsumer(TypedConsumer::class);

        $this->assertSame('ack', $this->deliver());
        [$event, $delivery] = TypedConsumer::$received[0];
        $this->assertEquals($this->order(), $event);
        $this->assertSame('2026-01-02T03:04:05.678901+02:00', $event->createdAt->format('Y-m-d\TH:i:s.uP'));
        $this->assertSame('order.created', $delivery->routingKey);
    }

    public function test_publish_uses_the_attribute(): void
    {
        $fake = Oxide::fake();
        Oxide::publish(new OrderCreatedV2('abc'), options: ['headers' => ['x-tenant' => '1']]);
        Oxide::publish(Str::of('plain.event'), ['a' => 1]);

        $fake->assertPublished(OrderCreatedV2::class, exchange: 'orders');
        $fake->assertPublishedTimes(OrderCreated::class, 0);
        $fake->assertPublished('plain.event', exchange: 'domain.events');
        $options = $fake->published('order.created')[0]['options'];
        $this->assertSame('2', $options['headers']['x-oxide-event-version']);
        $this->assertSame('1', $options['headers']['x-tenant']);
        $this->assertSame('order.created', $options['type']);

        $this->expectException(InvalidArgumentException::class);
        Oxide::publish($this);
    }

    public function test_an_event_missing_from_the_list_cannot_be_published(): void
    {
        $this->app['config']->set('oxide.amqp.events', [OrderCreatedV2::class]);
        Oxide::fake();
        Oxide::publish(new OrderCreatedV2('abc'));

        $this->expectException(LogicException::class);
        Oxide::publish($this->order());
    }

    public function test_each_version_goes_to_its_own_handler(): void
    {
        $this->app->make(EventRegistry::class)->registerConsumer(TypedConsumer::class);

        $this->assertSame('ack', $this->deliver(['headers' => ['x-oxide-event-version' => '2'], 'body' => '{"orderUuid":"abc"}']));
        $this->assertEquals(new OrderCreatedV2('abc'), TypedConsumer::$received[0][0]);

        // Without the header it is version 1, so services that publish arrays keep working.
        $this->assertSame('ack', $this->deliver(['headers' => []]));
        $this->assertInstanceOf(OrderCreated::class, TypedConsumer::$received[1][0]);

        $this->assertSame('reject', $this->deliver(['headers' => ['x-oxide-event-version' => '3']]));
        $this->assertCount(2, TypedConsumer::$received);
    }

    #[DataProvider('invalidBodies')]
    public function test_a_payload_that_does_not_fit_is_dead_lettered_without_retries(string $body): void
    {
        $this->app->make(EventRegistry::class)->registerConsumer(TypedConsumer::class);

        $this->assertSame('reject', $this->deliver(['body' => $body]));
        $this->assertSame([], TypedConsumer::$received);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function invalidBodies(): iterable
    {
        $valid = '{"orderId":1,"total":{"cents":1,"currency":"EUR"},"createdAt":"2026-01-01T00:00:00Z"}';
        yield 'not JSON' => ['hello'];
        yield 'empty' => [''];
        yield 'missing property' => ['{"orderId":1}'];
        yield 'wrong type' => [str_replace('"orderId":1', '"orderId":"1"', $valid)];
        yield 'null' => [str_replace('"orderId":1', '"orderId":null', $valid)];
        yield 'unknown enum value' => [str_replace('EUR', 'GBP', $valid)];
        yield 'bad date' => [str_replace('2026-01-01T00:00:00Z', 'soonish', $valid)];
        yield 'bad nested object' => [str_replace('"cents":1', '"cents":"x"', $valid)];
    }

    public function test_unknown_properties_are_ignored_and_ints_fit_floats(): void
    {
        $event = EventSchema::fromPayload(OrderCreated::class, [
            'orderId' => 1, 'total' => ['cents' => 1, 'currency' => 'EUR'], 'createdAt' => '2026-01-01', 'discount' => 5, 'new' => true,
        ]);
        $this->assertSame(5.0, $event->discount);
    }

    /**
     * @param  array<string, mixed>  $published
     * @param  array<string, mixed>  $expected
     */
    #[DataProvider('schemas')]
    public function test_schema_problems(array $published, array $expected, ?string $problem): void
    {
        $this->assertSame($problem === null ? [] : [$problem], EventSchema::problems($published, $expected));
    }

    /**
     * @return iterable<string, array{array<string, mixed>, array<string, mixed>, string|null}>
     */
    public static function schemas(): iterable
    {
        $int = ['type' => 'int'];
        yield 'same' => [['a' => $int], ['a' => $int], null];
        yield 'added' => [['a' => $int, 'b' => $int], ['a' => $int], null];
        yield 'removed' => [[], ['a' => $int], 'a is missing'];
        yield 'removed but optional' => [[], ['a' => $int + ['optional' => true]], null];
        yield 'became nullable' => [['a' => $int + ['nullable' => true]], ['a' => $int], 'a can be null'];
        yield 'int to float' => [['a' => $int], ['a' => ['type' => 'float']], null];
        yield 'float to int' => [['a' => ['type' => 'float']], ['a' => $int], 'a is float, not int'];
        yield 'wider union' => [['a' => $int], ['a' => ['type' => 'int|string']], null];
        yield 'narrower union' => [['a' => ['type' => 'int|string']], ['a' => $int], 'a is int|string, not int'];
        yield 'anything accepted' => [['a' => ['type' => 'array']], ['a' => ['type' => 'mixed', 'nullable' => true]], null];
        yield 'enum value added' => [['a' => ['type' => 'string', 'values' => ['x', 'y']]], ['a' => ['type' => 'string', 'values' => ['x']]], 'a can be y'];
        yield 'enum value removed' => [['a' => ['type' => 'string', 'values' => ['x']]], ['a' => ['type' => 'string', 'values' => ['x', 'y']]], null];
        yield 'enum became string' => [['a' => ['type' => 'string']], ['a' => ['type' => 'string', 'values' => ['x']]], 'a can be any value'];
        yield 'nested' => [['a' => ['type' => 'object', 'fields' => []]], ['a' => ['type' => 'object', 'fields' => ['b' => $int]]], 'a.b is missing'];
    }

    public function test_export_then_check_and_refuse_breaking_changes(): void
    {
        $this->app['config']->set('oxide.amqp.events', [OrderCreated::class]);
        $this->artisan('oxide:events:export')->assertSuccessful();
        $this->artisan('oxide:events:check')->expectsOutputToContain('compatible')->assertSuccessful();

        // Added event: harmless, but the file must be updated.
        $this->app['config']->set('oxide.amqp.events', [OrderCreatedV2::class, OrderCreated::class]);
        $this->artisan('oxide:events:check')->expectsOutputToContain('out of date')->assertFailed();
        $this->artisan('oxide:events:export')->assertSuccessful();
        $this->artisan('oxide:events:check')->assertSuccessful();

        $this->app['config']->set('oxide.amqp.events', [OrderCreatedV2::class]);
        $this->artisan('oxide:events:check')->expectsOutputToContain('order.created v1 is no longer published')->assertFailed();
        $before = file_get_contents($this->dir.'/own.json');
        $this->artisan('oxide:events:export')->assertFailed();
        $this->assertSame($before, file_get_contents($this->dir.'/own.json'));
        $this->artisan('oxide:events:export --force')->assertSuccessful();
        $this->artisan('oxide:events:check')->assertSuccessful();
    }

    public function test_check_compares_with_other_services_in_both_directions(): void
    {
        $this->app->make(EventRegistry::class)->registerConsumer(TypedConsumer::class);
        $this->artisan('oxide:events:export')->assertSuccessful();

        $schema = EventSchema::describe(OrderCreated::class, published: true);
        $write = fn (string $name, array $publishes, array $consumes = []) => file_put_contents(
            "{$this->dir}/{$name}.json",
            (new EventContract($name, $publishes, $consumes))->toJson(),
        );
        $check = fn () => $this->artisan('oxide:events:check', ['--with' => [$this->dir]]);

        $write('shop', []);
        $check()->expectsOutputToContain('No given service publishes [order.created]')->assertSuccessful();

        $write('shop', ['order.created' => [1 => $schema]]);
        $check()->assertSuccessful();

        $write('shop', ['order.created' => [3 => $schema]]);
        $check()->expectsOutputToContain('order.created v3 from shop: it has no handler for this version')->assertFailed();

        unset($schema['orderId']);
        $write('shop', ['order.created' => [1 => $schema]]);
        $check()->expectsOutputToContain('billing-service cannot read order.created v1 from shop: orderId is missing')->assertFailed();

        // The other direction: a consumer elsewhere needs something this service does not send.
        unlink($this->dir.'/shop.json');
        $this->app['config']->set('oxide.amqp.events', [OrderCreated::class]);
        $this->artisan('oxide:events:export')->assertSuccessful();
        $write('mailer', [], [['event' => 'order.*', 'version' => 1, 'queue' => null, 'fields' => ['email' => ['type' => 'string']]]]);
        $check()->expectsOutputToContain('mailer cannot read order.created v1 from billing-service: email is missing')->assertFailed();
    }

    public function test_event_map(): void
    {
        $this->app['config']->set('oxide.amqp.events', [OrderCreated::class]);
        $this->app->make(EventRegistry::class)->registerConsumer(TypedConsumer::class)->on('order.*', static fn (): bool => true);

        $this->artisan('oxide:events')->expectsOutputToContain('TypedConsumer@createdV2')->assertSuccessful();
        $this->artisan('oxide:events --mermaid')
            ->expectsOutput("flowchart LR\n    s0[\"billing-service\"]\n    e0([\"order.created v1\"])\n    s0 --> e0\n    e0 --> s0")
            ->assertSuccessful();
    }
}
