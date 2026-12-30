"""Motor stateful de detecção de fraude PIX com janelas deslizantes em memória."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class PixTransactionEvent:
    tx_id: str
    source_account_id: str
    target_pix_key: str
    target_risk_tier: str
    amount_brl: float
    origin_city: str
    origin_state: str
    device_id: str
    tx_status: str
    cdc_op: str
    event_time_utc: datetime


@dataclass(frozen=True)
class FraudDecision:
    risk_score: int
    is_fraud: bool
    severity: str
    triggered_rules: list[str]

    @property
    def rule_summary(self) -> str:
        return ", ".join(self.triggered_rules) if self.triggered_rules else "none"


class StatefulFraudDetector:
    """Avalia transações PIX com regras de valor, risco, velocidade (60s) e geo-jump (5m)."""

    def __init__(
        self,
        high_amount_brl: float = 15000.0,
        velocity_window_sec: int = 60,
        velocity_max_tx: int = 4,
        geo_jump_window_sec: int = 300,
    ) -> None:
        self.high_amount_brl = high_amount_brl
        self.velocity_window = timedelta(seconds=velocity_window_sec)
        self.velocity_max_tx = velocity_max_tx
        self.geo_jump_window = timedelta(seconds=geo_jump_window_sec)

        # Estado em memória por conta: deque de (event_time_utc, origin_state, amount_brl)
        self._account_history: dict[str, deque[tuple[datetime, str, float]]] = defaultdict(deque)

    def _evict_expired(self, account_id: str, now: datetime) -> deque[tuple[datetime, str, float]]:
        history = self._account_history[account_id]
        max_window = max(self.velocity_window, self.geo_jump_window)
        cutoff = now - max_window
        while history and history[0][0] < cutoff:
            history.popleft()
        return history

    def evaluate(self, event: PixTransactionEvent) -> FraudDecision:
        history = self._evict_expired(event.source_account_id, event.event_time_utc)
        rules: list[str] = []
        score = 0

        # Regra 1: Alto valor anômalo
        if event.amount_brl >= self.high_amount_brl:
            rules.append("HIGH_AMOUNT_ANOMALY")
            score += 55

        # Regra 2: Chave PIX de destino marcada como alto risco
        if event.target_risk_tier == "high":
            rules.append("HIGH_RISK_TARGET_KEY")
            score += 50

        # Regra 3: Rajada / Smurfing (janela deslizante de 60s)
        velocity_cutoff = event.event_time_utc - self.velocity_window
        recent_tx_count = sum(1 for ts, _, _ in history if ts >= velocity_cutoff) + 1
        if recent_tx_count >= self.velocity_max_tx:
            rules.append("VELOCITY_BURST_60S")
            score += 50

        # Regra 4: Viagem impossível (mudança de estado em janela curta de 5 min)
        geo_cutoff = event.event_time_utc - self.geo_jump_window
        recent_states = {state for ts, state, _ in history if ts >= geo_cutoff}
        if recent_states and event.origin_state not in recent_states:
            rules.append("IMPOSSIBLE_GEO_JUMP")
            score += 60

        # Atualiza estado após avaliar
        history.append((event.event_time_utc, event.origin_state, event.amount_brl))

        capped_score = min(score, 100)
        is_fraud = capped_score >= 50
        if capped_score >= 85:
            severity = "CRITICAL"
        elif capped_score >= 50:
            severity = "HIGH"
        elif capped_score >= 25:
            severity = "MEDIUM"
        else:
            severity = "LOW"

        return FraudDecision(
            risk_score=capped_score,
            is_fraud=is_fraud,
            severity=severity,
            triggered_rules=rules,
        )
