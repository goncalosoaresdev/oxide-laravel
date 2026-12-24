<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

use Illuminate\Http\Client\Factory as HttpFactory;
use Illuminate\Http\Client\PendingRequest;
use InvalidArgumentException;
use OxidePhp\Laravel\Amqp\Exceptions\AmqpPublishException;

/**
 * The few RabbitMQ management API calls the `oxide:dlq:*` commands need. Unlike
 * `oxide_amqp_publish()`, it also works in the plain `php` CLI.
 */
final readonly class ManagementApi
{
    public function __construct(
        private HttpFactory $http,
        private string $url,
        private string $user,
        #[\SensitiveParameter] private string $password,
        private string $vhost = '/',
    ) {}

    /**
     * @param  array<string, mixed>  $config
     */
    public static function fromConfig(HttpFactory $http, array $config): self
    {
        $amqp = parse_url((string) ($config['amqp_url'] ?? ''));
        $amqp = is_array($amqp) ? $amqp : [];

        $url = rtrim((string) ($config['url'] ?? ''), '/');
        if ($url === '') {
            if (! isset($amqp['host'])) {
                throw new InvalidArgumentException('Set OXIDE_AMQP_URL or OXIDE_RABBITMQ_API_URL to reach the RabbitMQ management API.');
            }
            $url = ($amqp['scheme'] ?? '') === 'amqps'
                ? "https://{$amqp['host']}:15671"
                : "http://{$amqp['host']}:15672";
        }

        $path = substr($amqp['path'] ?? '', 1);

        return new self(
            http: $http,
            url: $url,
            user: (string) ($config['user'] ?? rawurldecode($amqp['user'] ?? 'guest')),
            password: (string) ($config['password'] ?? rawurldecode($amqp['pass'] ?? 'guest')),
            vhost: $path === '' ? '/' : rawurldecode($path),
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function queue(string $queue): array
    {
        return (array) $this->request()->get($this->queuePath($queue))->throw()->json();
    }

    /**
     * Read messages from the head of a queue. Without `$remove` they are put back.
     *
     * @return list<DeadLetter>
     */
    public function get(string $queue, int $count, bool $remove = false): array
    {
        $messages = (array) $this->request()->post($this->queuePath($queue).'/get', [
            'count' => $count,
            'ackmode' => $remove ? 'ack_requeue_false' : 'ack_requeue_true',
            'encoding' => 'base64',
        ])->throw()->json();

        return array_map(DeadLetter::fromApi(...), array_values($messages));
    }

    /**
     * Publish straight to one queue.
     *
     * @param  array<string, mixed>  $properties
     */
    public function publishToQueue(string $queue, string $body, array $properties): void
    {
        $properties['headers'] = (object) ($properties['headers'] ?? []);

        $response = $this->request()->post('/api/exchanges/'.rawurlencode($this->vhost).'/amq.default/publish', [
            'properties' => (object) $properties,
            'routing_key' => $queue,
            'payload' => base64_encode($body),
            'payload_encoding' => 'base64',
        ])->throw();

        if ($response->json('routed') !== true) {
            throw new AmqpPublishException("Queue [{$queue}] does not exist.");
        }
    }

    public function purge(string $queue): void
    {
        $this->request()->delete($this->queuePath($queue).'/contents')->throw();
    }

    private function queuePath(string $queue): string
    {
        return '/api/queues/'.rawurlencode($this->vhost).'/'.rawurlencode($queue);
    }

    private function request(): PendingRequest
    {
        return $this->http->baseUrl($this->url)
            ->withBasicAuth($this->user, $this->password)
            ->connectTimeout(5)
            ->timeout(30);
    }
}
