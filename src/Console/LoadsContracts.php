<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Console;

use OxidePhp\Laravel\Amqp\EventRegistry;
use OxidePhp\Laravel\Events\EventContract;

/** @internal */
trait LoadsContracts
{
    private function contractFromCode(EventRegistry $registry): EventContract
    {
        $config = $this->laravel->make('config');

        return EventContract::fromCode(
            (string) $config->get('oxide.service_name', 'laravel'),
            array_values((array) $config->get('oxide.amqp.events', [])),
            $registry,
        );
    }

    private function contractPath(): string
    {
        $path = $this->option('path') ?? $this->laravel->make('config')->get('oxide.amqp.contract');

        return is_string($path) && $path !== '' ? $path : $this->laravel->basePath('oxide-events.json');
    }

    /**
     * Contracts of the services given with `--with`, without this service's own.
     *
     * @return list<EventContract>
     */
    private function otherContracts(EventContract $own): array
    {
        $contracts = [];
        foreach ((array) $this->option('with') as $path) {
            foreach (is_dir((string) $path) ? (glob("{$path}/*.json") ?: []) : [(string) $path] as $file) {
                $contract = EventContract::fromFile($file);
                if ($contract->service !== $own->service) {
                    $contracts[] = $contract;
                }
            }
        }

        return $contracts;
    }
}
