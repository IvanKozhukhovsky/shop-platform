CREATE SCHEMA IF NOT EXISTS reporting;

-- Материализованное представление для ежедневных продаж
CREATE TABLE IF NOT EXISTS reporting.daily_sales (
    date DATE NOT NULL,
    amount_cents BIGINT NOT NULL DEFAULT 0,
    order_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (date)
);

CREATE INDEX idx_daily_sales_date ON reporting.daily_sales(date DESC);

-- Материализованное представление для заказов по статусам
CREATE TABLE IF NOT EXISTS reporting.orders_by_status (
    status TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 0,
    total_amount_cents BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (status)
);

CREATE INDEX idx_orders_by_status_status ON reporting.orders_by_status(status);

-- Таблица для отслеживания обработанных событий (идемпотентность)
CREATE TABLE IF NOT EXISTS reporting.processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_processed_events_event_type ON reporting.processed_events(event_type);
CREATE INDEX idx_processed_events_aggregate_id ON reporting.processed_events(aggregate_id);
CREATE INDEX idx_processed_events_occurred_at ON reporting.processed_events(occurred_at);

-- Инициализация статусов заказов (если нужно)
INSERT INTO reporting.orders_by_status (status, count, total_amount_cents)
VALUES 
    ('pending', 0, 0),
    ('confirmed', 0, 0),
    ('cancelled', 0, 0),
    ('failed', 0, 0)
ON CONFLICT (status) DO NOTHING;

