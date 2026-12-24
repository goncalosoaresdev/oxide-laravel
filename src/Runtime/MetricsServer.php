<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Runtime;

use Closure;
use RuntimeException;
use Throwable;

/**
 * Answers `GET /metrics` from a long-running command, one client at a time, while the command waits.
 */
final class MetricsServer
{
    /** @var resource */
    private $socket;

    /**
     * @param  string  $address  For example `0.0.0.0:9090`.
     * @param  Closure(): string  $metrics
     */
    public function __construct(string $address, private readonly Closure $metrics)
    {
        $socket = @stream_socket_server("tcp://{$address}", $code, $error);
        if ($socket === false) {
            throw new RuntimeException("Cannot listen on [{$address}]: {$error}");
        }
        $this->socket = $socket;
    }

    public function address(): string
    {
        return (string) stream_socket_get_name($this->socket, false);
    }

    /**
     * Serve clients for `$seconds`, or only those already waiting when it is 0. Returns early on a signal.
     */
    public function serve(float $seconds = 0): void
    {
        $end = microtime(true) + $seconds;
        do {
            $left = max(0.0, $end - microtime(true));
            $read = [$this->socket];
            $write = $except = null;
            // False when a signal arrives, so the command can stop.
            $ready = @stream_select($read, $write, $except, (int) $left, (int) (fmod($left, 1) * 1_000_000));
            if ($ready === false) {
                return;
            }
            if ($ready > 0 && ($client = @stream_socket_accept($this->socket, 0)) !== false) {
                $this->answer($client);
            }
        } while (microtime(true) < $end);
    }

    /**
     * @param  resource  $client
     */
    private function answer($client): void
    {
        stream_set_timeout($client, 1);
        $request = (string) fgets($client, 4096);
        // Read the headers too: closing with unread data resets the connection. A slow client gets 1 second in all.
        $end = microtime(true) + 1;
        while (microtime(true) < $end && ! in_array(fgets($client, 4096), [false, "\r\n", "\n"], true)) {
            continue;
        }

        if (preg_match('#^GET /metrics[ ?]#', $request) === 1) {
            try {
                [$status, $body] = ['200 OK', ($this->metrics)()];
            } catch (Throwable $e) {
                report($e);
                [$status, $body] = ['500 Internal Server Error', ''];
            }
        } else {
            [$status, $body] = ['404 Not Found', ''];
        }
        @fwrite($client, "HTTP/1.1 {$status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: ".strlen($body)."\r\nConnection: close\r\n\r\n{$body}");
        fclose($client);
    }
}
