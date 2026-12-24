<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Runtime;

/** Reports to the runtime's `/metrics`. Does nothing outside OxidePHP or on older runtimes. */
final class Metrics
{
    /**
     * @param  array<string, string>  $labels
     */
    public static function increment(string $name, array $labels = []): void
    {
        if (function_exists('oxide_metric_inc')) {
            \oxide_metric_inc($name, $labels);
        }
    }
}
