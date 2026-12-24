<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Events;

use RuntimeException;

/** The event does not fit the class that should receive it. Trying again cannot help. */
final class InvalidEventException extends RuntimeException {}
