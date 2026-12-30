"""Testes unitários para o parsing de envelopes CDC do Debezium."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from streaming.processor import parse_cdc_message, parse_debezium_timestamp


def test_parse_debezium_timestamp_formats() -> None:
    expected = datetime(2026, 5, 1, 15, 30, 0, tzinfo=UTC)

    assert parse_debezium_timestamp("2026-05-01T15:30:00Z") == expected
    assert parse_debezium_timestamp(int(expected.timestamp() * 1_000_000)) == expected
    assert parse_debezium_timestamp(int(expected.timestamp() * 1_000)) == expected


def test_parse_cdc_message_insert_payload() -> None:
    raw = json.dumps(
        {
            "op": "c",
            "after": {
                "tx_id": "PIX-ABC123",
                "source_account_id": "ACC-00042",
                "target_pix_key": "laranja.conta01@pix-alert.br",
                "target_risk_tier": "high",
                "amount_brl": 18500.75,
                "origin_city": "Curitiba",
                "origin_state": "PR",
                "device_id": "DEV-00042",
                "tx_status": "settled",
                "created_at_utc": "2026-05-01T15:30:00Z",
            },
        }
    ).encode("utf-8")

    event = parse_cdc_message(raw)
    assert event is not None
    assert event.tx_id == "PIX-ABC123"
    assert event.source_account_id == "ACC-00042"
    assert event.amount_brl == 18500.75
    assert event.origin_state == "PR"
    assert event.cdc_op == "c"
    assert event.event_time_utc == datetime(2026, 5, 1, 15, 30, 0, tzinfo=UTC)


def test_parse_cdc_message_ignores_delete_without_after() -> None:
    raw = json.dumps({"op": "d", "before": {"tx_id": "PIX-OLD"}, "after": None}).encode("utf-8")
    assert parse_cdc_message(raw) is None
