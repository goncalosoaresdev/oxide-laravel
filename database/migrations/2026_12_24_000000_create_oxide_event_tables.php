<?php

declare(strict_types=1);

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function getConnection(): ?string
    {
        return config('oxide.outbox.connection');
    }

    public function up(): void
    {
        $schema = Schema::connection($this->getConnection());

        // Events waiting to be published. Rows are deleted once RabbitMQ has the event.
        $schema->create(config('oxide.outbox.table', 'oxide_outbox'), static function (Blueprint $table): void {
            $table->id();
            $table->longText('message');
            $table->unsignedInteger('attempts')->default(0);
            $table->text('last_error')->nullable();
            $table->unsignedBigInteger('available_at')->index();
            $table->unsignedBigInteger('created_at');
        });

        // Events that #[Consume(idempotent: true)] handlers have already processed.
        $schema->create(config('oxide.inbox.table', 'oxide_inbox'), static function (Blueprint $table): void {
            $table->char('id', 64)->primary();
            $table->unsignedBigInteger('processed_at')->index();
        });
    }

    public function down(): void
    {
        $schema = Schema::connection($this->getConnection());
        $schema->dropIfExists(config('oxide.outbox.table', 'oxide_outbox'));
        $schema->dropIfExists(config('oxide.inbox.table', 'oxide_inbox'));
    }
};
