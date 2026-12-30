"""Testes unitários do motor stateful de detecção de fraude PIX."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from streaming.fraud_rules import PixTransactionEvent, StatefulFraudDetector


def _make_event(
    *,
    tx_id: str = "PIX-001",
    account_id: str = "ACC-00001",
    target_risk_tier: str = "low",
    amount_brl: float = 250.0,
    origin_city: str = "São Paulo",
    origin_state: str = "SP",
    event_time_utc: datetime | None = None,
) -> PixTransactionEvent:
    return PixTransactionEvent(
        tx_id=tx_id,
        source_account_id=account_id,
        target_pix_key="dest@pix.br",
        target_risk_tier=target_risk_tier,
        amount_brl=amount_brl,
        origin_city=origin_city,
        origin_state=origin_state,
        device_id="DEV-00001",
        tx_status="settled",
        cdc_op="c",
        event_time_utc=event_time_utc or datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC),
    )


def test_normal_transaction_is_approved() -> None:
    detector = StatefulFraudDetector()
    decision = detector.evaluate(_make_event(amount_brl=180.50))

    assert decision.is_fraud is False
    assert decision.severity == "LOW"
    assert decision.risk_score == 0
    assert decision.triggered_rules == []
    assert decision.rule_summary == "none"


def test_high_amount_and_risk_key_triggers_critical() -> None:
    detector = StatefulFraudDetector(high_amount_brl=15000.0)
    decision = detector.evaluate(_make_event(amount_brl=22500.0, target_risk_tier="high"))

    assert decision.is_fraud is True
    assert decision.severity == "CRITICAL"
    assert decision.risk_score == 100
    assert "HIGH_AMOUNT_ANOMALY" in decision.triggered_rules
    assert "HIGH_RISK_TARGET_KEY" in decision.triggered_rules


def test_high_risk_target_key_standalone_triggers_high() -> None:
    detector = StatefulFraudDetector()
    decision = detector.evaluate(_make_event(amount_brl=3200.0, target_risk_tier="high"))

    assert decision.is_fraud is True
    assert decision.severity == "HIGH"
    assert decision.risk_score == 50
    assert decision.triggered_rules == ["HIGH_RISK_TARGET_KEY"]


def test_velocity_burst_within_60s_window() -> None:
    detector = StatefulFraudDetector(velocity_window_sec=60, velocity_max_tx=4)
    base = datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC)

    for idx in range(3):
        dec = detector.evaluate(
            _make_event(tx_id=f"PIX-{idx}", event_time_utc=base + timedelta(seconds=idx * 10))
        )
        assert dec.is_fraud is False

    burst_decision = detector.evaluate(
        _make_event(tx_id="PIX-3", event_time_utc=base + timedelta(seconds=35))
    )
    assert burst_decision.is_fraud is True
    assert burst_decision.severity == "HIGH"
    assert "VELOCITY_BURST_60S" in burst_decision.triggered_rules


def test_impossible_geo_jump_and_window_expiration() -> None:
    detector = StatefulFraudDetector(geo_jump_window_sec=300)
    base = datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC)

    first = detector.evaluate(
        _make_event(tx_id="PIX-SP", origin_city="São Paulo", origin_state="SP", event_time_utc=base)
    )
    assert first.is_fraud is False

    # Mudança de SP para Manaus em 2 minutos dispara viagem impossível
    jump = detector.evaluate(
        _make_event(
            tx_id="PIX-AM",
            origin_city="Manaus",
            origin_state="AM",
            event_time_utc=base + timedelta(minutes=2),
        )
    )
    assert jump.is_fraud is True
    assert "IMPOSSIBLE_GEO_JUMP" in jump.triggered_rules

    # Após expirar a janela de 5 minutos, novo estado sem histórico recente passa normalmente
    after_window = detector.evaluate(
        _make_event(
            tx_id="PIX-RJ",
            origin_city="Rio de Janeiro",
            origin_state="RJ",
            event_time_utc=base + timedelta(minutes=10),
        )
    )
    assert after_window.is_fraud is False
    assert after_window.triggered_rules == []
