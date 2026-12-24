<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Runtime {
    // Stands in for the runtime's function, which only exists inside OxidePHP.
    function function_exists(string $name): bool
    {
        return $name === 'oxide_metric_inc' || \function_exists($name);
    }
}

namespace {
    if (! function_exists('oxide_metric_inc')) {
        /**
         * @param  array<string, string>  $labels
         */
        function oxide_metric_inc(string $name, array $labels = [], float $value = 1.0): bool
        {
            OxidePhp\Laravel\Tests\MetricsTest::$metrics[] = $name.' '.implode(' ', $labels);

            return true;
        }
    }
}

namespace OxidePhp\Laravel\Tests {
    use OxidePhp\Laravel\Amqp\Disposition;
    use OxidePhp\Laravel\Amqp\EventRegistry;
    use OxidePhp\Laravel\Facades\Oxide;
    use OxidePhp\Laravel\Queue\DeliveryDispatcher;
    use OxidePhp\Laravel\Runtime\MetricsServer;
    use OxidePhp\Laravel\Tests\Fixtures\TypedConsumer;
    use RuntimeException;

    final class MetricsTest extends TestCase
    {
        /** @var list<string> */
        public static array $metrics = [];

        public function test_each_event_is_counted_once_with_its_outcome(): void
        {
            Oxide::fake();
            $fail = static fn () => throw new RuntimeException('failed');
            $this->app->make(EventRegistry::class)
                ->on('ok.*', static fn (): bool => true)
                ->on('nacked', static fn (): Disposition => Disposition::Nack)
                ->on('odd', static fn (): string => 'whatever')
                ->on('flaky', $fail, tries: 2)
                ->on('broken', $fail)
                ->registerConsumer(TypedConsumer::class);
            $dispatcher = $this->app->make(DeliveryDispatcher::class);
            self::$metrics = [];

            $handle = static fn (string $event, array $headers = []) => $dispatcher->handle(
                ['queue' => 'q', 'routing_key' => $event, 'body' => '{}', 'headers' => $headers],
            );
            $handle('ok.1');
            $handle('nacked');
            $handle('odd');
            $handle('flaky');
            $handle('flaky', ['x-oxide-attempts' => '2']);
            $handle('order.created');
            $handle('order.created', ['x-oxide-event-version' => '9']);
            $handle('unknown.123');
            try {
                $handle('broken');
                $this->fail('With one try the runtime handles the exception.');
            } catch (RuntimeException) {
            }

            $this->assertSame(array_map(static fn (string $labels): string => "oxide_events_processed_total {$labels}", [
                'ok.* q ack', 'nacked q nack', 'odd q other', 'flaky q retry', 'flaky q failed',
                'order.created q invalid', 'order.created q invalid', 'other q unhandled', 'broken q error',
            ]), self::$metrics);
        }

        public function test_metrics_server(): void
        {
            $server = new MetricsServer('127.0.0.1:0', static fn (): string => "up 1\n");
            $get = static function (string $request) use ($server): string {
                $client = stream_socket_client('tcp://'.$server->address());
                fwrite($client, $request);
                $server->serve();

                return (string) stream_get_contents($client);
            };

            $this->assertStringEndsWith("\r\n\r\nup 1\n", $get("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"));
            $this->assertStringStartsWith('HTTP/1.1 404', $get("GET /other HTTP/1.1\r\n\r\n"));

            // A client that sends nothing is given up on.
            $start = microtime(true);
            $this->assertStringStartsWith('HTTP/1.1 404', $get(''));
            $this->assertLessThan(3, microtime(true) - $start);
        }
    }
}
