<?php

declare(strict_types=1);

namespace OxidePhp\Laravel\Tests\Fixtures;

use Illuminate\Http\JsonResponse;

final class StatefulController
{
    private int $calls = 0;

    public function index(): JsonResponse
    {
        $this->calls++;

        return new JsonResponse([
            'instance_id' => spl_object_id($this),
            'calls' => $this->calls,
        ]);
    }
}
