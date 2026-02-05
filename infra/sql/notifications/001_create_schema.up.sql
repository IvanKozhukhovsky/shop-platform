CREATE SCHEMA IF NOT EXISTS notifications;

-- Таблица для хранения истории доставки уведомлений
CREATE TABLE IF NOT EXISTS notifications.deliveries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    type TEXT NOT NULL CHECK (type IN ('email', 'webhook')),
    event_type TEXT NOT NULL,
    event_id TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'failed', 'dead_letter')),
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    webhook_url TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);

CREATE INDEX idx_deliveries_event_type ON notifications.deliveries(event_type);
CREATE INDEX idx_deliveries_aggregate_id ON notifications.deliveries(aggregate_id);
CREATE INDEX idx_deliveries_status ON notifications.deliveries(status);
CREATE INDEX idx_deliveries_created_at ON notifications.deliveries(created_at);
CREATE UNIQUE INDEX idx_deliveries_event_id ON notifications.deliveries(event_id);

-- Таблица для dead-letter queue
CREATE TABLE IF NOT EXISTS notifications.dead_letter_queue (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    delivery_id UUID NOT NULL REFERENCES notifications.deliveries(id) ON DELETE CASCADE,
    original_payload JSONB NOT NULL,
    error_message TEXT NOT NULL,
    retry_count INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_dlq_delivery_id ON notifications.dead_letter_queue(delivery_id);
CREATE INDEX idx_dlq_created_at ON notifications.dead_letter_queue(created_at);

