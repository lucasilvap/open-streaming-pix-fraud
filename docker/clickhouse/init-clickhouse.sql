CREATE DATABASE IF NOT EXISTS pix;

-- Tabela principal de eventos PIX enriquecidos em tempo real (OLAP)
CREATE TABLE IF NOT EXISTS pix.pix_events (
    tx_id String,
    source_account_id String,
    target_pix_key String,
    target_risk_tier LowCardinality(String),
    amount_brl Float64,
    origin_city LowCardinality(String),
    origin_state LowCardinality(String),
    device_id String,
    tx_status LowCardinality(String),
    cdc_op LowCardinality(String),
    risk_score UInt16,
    is_fraud UInt8,
    triggered_rules Array(String),
    event_time_utc DateTime64(3, 'UTC'),
    processed_at_utc DateTime64(3, 'UTC'),
    ingestion_latency_ms UInt32
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time_utc)
ORDER BY (event_time_utc, source_account_id, tx_id);

-- Tabela dedicada aos alertas de fraude para consulta instantânea e auditoria
CREATE TABLE IF NOT EXISTS pix.fraud_alerts (
    alert_id String,
    tx_id String,
    source_account_id String,
    amount_brl Float64,
    origin_city LowCardinality(String),
    origin_state LowCardinality(String),
    risk_score UInt16,
    severity LowCardinality(String),
    triggered_rules Array(String),
    rule_summary String,
    event_time_utc DateTime64(3, 'UTC'),
    detected_at_utc DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time_utc)
ORDER BY (event_time_utc, severity, alert_id);

-- Tabela agregada por minuto mantida automaticamente por Materialized View no ClickHouse
CREATE TABLE IF NOT EXISTS pix.pix_metrics_1m (
    minute_utc DateTime('UTC'),
    origin_state LowCardinality(String),
    tx_count UInt64,
    fraud_count UInt64,
    total_volume_brl Float64,
    fraud_volume_brl Float64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMMDD(minute_utc)
ORDER BY (minute_utc, origin_state);

CREATE MATERIALIZED VIEW IF NOT EXISTS pix.mv_pix_metrics_1m
TO pix.pix_metrics_1m
AS
SELECT
    toStartOfMinute(event_time_utc) AS minute_utc,
    origin_state,
    toUInt64(1) AS tx_count,
    toUInt64(is_fraud) AS fraud_count,
    amount_brl AS total_volume_brl,
    if(is_fraud = 1, amount_brl, 0.0) AS fraud_volume_brl
FROM pix.pix_events;
