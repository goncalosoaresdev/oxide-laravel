<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Amqp;

enum Disposition: string
{
    case Ack = 'ack';
    case Nack = 'nack';
    case Requeue = 'requeue';
    case Reject = 'reject';
    case RejectRequeue = 'reject_requeue';
}
