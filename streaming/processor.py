"""Consumidor CDC em tempo real: Redpanda -> Motor de Fraude Stateful -> Alertas + ClickHouse."""

from __future__ import annotations

import json
import logging
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.exceptions import ClickHouseError
from confluent_kafka import Consumer, KafkaError, Producer

from streaming.config import StreamingConfig, load_config
from streaming.fraud_rules import PixTransactionEvent, StatefulFraudDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [stream-processor] %(levelname)s %(message)s",
)
LOGGER = logging.getLogger(__name__)


def parse_debezium_timestamp(raw_value: Any) -> datetime:
    """Converte timestamps Debezium (ISO8601 string ou epoch us/ms) em datetime UTC."""
    if isinstance(raw_value, str):
        return datetime.fromisoformat(raw_value.replace("Z", "+00:00")).astimezone(UTC)
    if isinstance(raw_value, int | float):
        if raw_value > 1e14:  # microssegundos
            return datetime.fromtimestamp(raw_value / 1_000_000, tz=UTC)
        if raw_value > 1e11:  # milissegundos
            return datetime.fromtimestamp(raw_value / 1_000, tz=UTC)
        return datetime.fromtimestamp(raw_value, tz=UTC)
    return datetime.now(UTC)


def parse_cdc_message(raw_payload: bytes) -> PixTransactionEvent | None:
    """Extrai PixTransactionEvent de uma mensagem JSON CDC produzida pelo Debezium."""
    body = json.loads(raw_payload.decode("utf-8"))
    payload = body.get("payload", body)
    after = payload.get("after")
    if not after:
        return None

    return PixTransactionEvent(
        tx_id=str(after["tx_id"]),
        source_account_id=str(after["source_account_id"]),
        target_pix_key=str(after["target_pix_key"]),
        target_risk_tier=str(after.get("target_risk_tier", "low")),
        amount_brl=float(after["amount_brl"]),
        origin_city=str(after["origin_city"]),
        origin_state=str(after["origin_state"]),
        device_id=str(after["device_id"]),
        tx_status=str(after.get("tx_status", "settled")),
        cdc_op=str(payload.get("op", "c")),
        event_time_utc=parse_debezium_timestamp(after.get("created_at_utc")),
    )


def _connect_clickhouse(cfg: StreamingConfig):
    for attempt in range(1, 30):
        try:
            client = clickhouse_connect.get_client(
                host=cfg.clickhouse_host,
                port=cfg.clickhouse_port,
                username=cfg.clickhouse_user,
                password=cfg.clickhouse_password,
                database=cfg.clickhouse_db,
            )
            client.ping()
            return client
        except (OSError, ClickHouseError) as exc:
            LOGGER.warning("Aguardando ClickHouse (tentativa %d): %s", attempt, exc)
            time.sleep(2)
    raise RuntimeError("Não foi possível conectar ao ClickHouse.")


def run_processor() -> None:
    cfg = load_config()
    ch_client = _connect_clickhouse(cfg)

    detector = StatefulFraudDetector(
        high_amount_brl=cfg.high_amount_brl,
        velocity_window_sec=cfg.velocity_window_sec,
        velocity_max_tx=cfg.velocity_max_tx,
        geo_jump_window_sec=cfg.geo_jump_window_sec,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": cfg.kafka_bootstrap_servers,
            "group.id": "pix-fraud-engine-v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    producer = Producer({"bootstrap.servers": cfg.kafka_bootstrap_servers})
    consumer.subscribe([cfg.cdc_topic])

    LOGGER.info(
        "Stream Processor conectado: consumindo '%s' -> publicando alertas em '%s' + ClickHouse",
        cfg.cdc_topic,
        cfg.alerts_topic,
    )

    events_batch: list[list[Any]] = []
    alerts_batch: list[list[Any]] = []
    last_flush = time.monotonic()
    total_processed = 0
    total_alerts = 0

    def flush_to_clickhouse() -> None:
        nonlocal events_batch, alerts_batch, last_flush
        if events_batch:
            ch_client.insert(
                "pix_events",
                events_batch,
                column_names=[
                    "tx_id",
                    "source_account_id",
                    "target_pix_key",
                    "target_risk_tier",
                    "amount_brl",
                    "origin_city",
                    "origin_state",
                    "device_id",
                    "tx_status",
                    "cdc_op",
                    "risk_score",
                    "is_fraud",
                    "triggered_rules",
                    "event_time_utc",
                    "processed_at_utc",
                    "ingestion_latency_ms",
                ],
            )
            events_batch = []
        if alerts_batch:
            ch_client.insert(
                "fraud_alerts",
                alerts_batch,
                column_names=[
                    "alert_id",
                    "tx_id",
                    "source_account_id",
                    "amount_brl",
                    "origin_city",
                    "origin_state",
                    "risk_score",
                    "severity",
                    "triggered_rules",
                    "rule_summary",
                    "event_time_utc",
                    "detected_at_utc",
                ],
            )
            alerts_batch = []
        producer.flush(timeout=1.0)
        last_flush = time.monotonic()

    try:
        while True:
            msg = consumer.poll(timeout=0.5)
            now_mono = time.monotonic()

            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                        LOGGER.warning("Erro Kafka: %s", msg.error())
                elif msg.value():
                    event = parse_cdc_message(msg.value())
                    if event is not None:
                        decision = detector.evaluate(event)
                        processed_at = datetime.now(UTC)
                        latency_ms = max(
                            0,
                            int((processed_at - event.event_time_utc).total_seconds() * 1000),
                        )

                        events_batch.append(
                            [
                                event.tx_id,
                                event.source_account_id,
                                event.target_pix_key,
                                event.target_risk_tier,
                                event.amount_brl,
                                event.origin_city,
                                event.origin_state,
                                event.device_id,
                                event.tx_status,
                                event.cdc_op,
                                decision.risk_score,
                                1 if decision.is_fraud else 0,
                                decision.triggered_rules,
                                event.event_time_utc,
                                processed_at,
                                min(latency_ms, 600_000),
                            ]
                        )
                        total_processed += 1

                        if decision.is_fraud:
                            alert_id = f"ALR-{uuid.uuid4().hex[:12].upper()}"
                            alert_payload = {
                                "alert_id": alert_id,
                                "tx_id": event.tx_id,
                                "source_account_id": event.source_account_id,
                                "amount_brl": event.amount_brl,
                                "origin_city": event.origin_city,
                                "origin_state": event.origin_state,
                                "risk_score": decision.risk_score,
                                "severity": decision.severity,
                                "triggered_rules": decision.triggered_rules,
                                "event_time_utc": event.event_time_utc.isoformat(),
                                "detected_at_utc": processed_at.isoformat(),
                            }
                            producer.produce(
                                cfg.alerts_topic,
                                key=event.source_account_id.encode("utf-8"),
                                value=json.dumps(alert_payload).encode("utf-8"),
                            )
                            alerts_batch.append(
                                [
                                    alert_id,
                                    event.tx_id,
                                    event.source_account_id,
                                    event.amount_brl,
                                    event.origin_city,
                                    event.origin_state,
                                    decision.risk_score,
                                    decision.severity,
                                    decision.triggered_rules,
                                    decision.rule_summary,
                                    event.event_time_utc,
                                    processed_at,
                                ]
                            )
                            total_alerts += 1

            if len(events_batch) >= 20 or (now_mono - last_flush) >= 1.0:
                if events_batch or alerts_batch:
                    flush_to_clickhouse()
                    if total_processed % 50 < 20:
                        LOGGER.info(
                            "Processados=%d | Alertas de fraude=%d",
                            total_processed,
                            total_alerts,
                        )
    finally:
        flush_to_clickhouse()
        consumer.close()


if __name__ == "__main__":
    run_processor()
