"""Configurações centralizadas carregadas via variáveis de ambiente."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class StreamingConfig:
    postgres_host: str
    postgres_port: int
    postgres_user: str
    postgres_password: str
    postgres_db: str
    kafka_bootstrap_servers: str
    cdc_topic: str
    alerts_topic: str
    clickhouse_host: str
    clickhouse_port: int
    clickhouse_db: str
    clickhouse_user: str
    clickhouse_password: str
    events_per_sec: float
    fraud_rate: float
    high_amount_brl: float
    velocity_window_sec: int
    velocity_max_tx: int
    geo_jump_window_sec: int


def load_config() -> StreamingConfig:
    return StreamingConfig(
        postgres_host=os.getenv("POSTGRES_HOST", "postgres-oltp"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
        postgres_user=os.getenv("POSTGRES_USER", "pix_oltp"),
        postgres_password=os.getenv("POSTGRES_PASSWORD", "pix_oltp_dev_pass"),
        postgres_db=os.getenv("POSTGRES_DB", "pix_bank"),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
        cdc_topic=os.getenv("CDC_TOPIC", "pix.public.pix_transactions"),
        alerts_topic=os.getenv("ALERTS_TOPIC", "pix.fraud.alerts"),
        clickhouse_host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        clickhouse_port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        clickhouse_db=os.getenv("CLICKHOUSE_DB", "pix"),
        clickhouse_user=os.getenv("CLICKHOUSE_USER", "pix_analytics"),
        clickhouse_password=os.getenv("CLICKHOUSE_PASSWORD", "pix_clickhouse_dev_pass"),
        events_per_sec=float(os.getenv("PIX_EVENTS_PER_SEC", "2.5")),
        fraud_rate=float(os.getenv("PIX_FRAUD_RATE", "0.14")),
        high_amount_brl=float(os.getenv("FRAUD_HIGH_AMOUNT_BRL", "15000.0")),
        velocity_window_sec=int(os.getenv("FRAUD_VELOCITY_WINDOW_SEC", "60")),
        velocity_max_tx=int(os.getenv("FRAUD_VELOCITY_MAX_TX", "4")),
        geo_jump_window_sec=int(os.getenv("FRAUD_GEO_JUMP_WINDOW_SEC", "300")),
    )
