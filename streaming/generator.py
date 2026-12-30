"""Gerador contínuo de transações PIX no PostgreSQL OLTP (com cenários realistas de fraude)."""

from __future__ import annotations

import logging
import random
import time
import uuid
from datetime import UTC, datetime

import psycopg2
from faker import Faker

from streaming.config import StreamingConfig, load_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [pix-generator] %(levelname)s %(message)s",
)
LOGGER = logging.getLogger(__name__)

BRAZIL_LOCATIONS: list[tuple[str, str]] = [
    ("São Paulo", "SP"),
    ("Rio de Janeiro", "RJ"),
    ("Belo Horizonte", "MG"),
    ("Curitiba", "PR"),
    ("Porto Alegre", "RS"),
    ("Brasília", "DF"),
    ("Recife", "PE"),
    ("Salvador", "BA"),
    ("Fortaleza", "CE"),
    ("Manaus", "AM"),
]

SUSPECT_PIX_KEYS: list[str] = [
    "laranja.conta01@pix-alert.br",
    "shell.empresa99@pix-alert.br",
    "crypto.offshore77@pix-alert.br",
    "+5511999990001",
    "+5521999990002",
]


def _connect_postgres(cfg: StreamingConfig):
    for attempt in range(1, 30):
        try:
            conn = psycopg2.connect(
                host=cfg.postgres_host,
                port=cfg.postgres_port,
                user=cfg.postgres_user,
                password=cfg.postgres_password,
                dbname=cfg.postgres_db,
            )
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError as exc:
            LOGGER.warning("Aguardando PostgreSQL OLTP (tentativa %d): %s", attempt, exc)
            time.sleep(2)
    raise RuntimeError("Não foi possível conectar ao PostgreSQL OLTP.")


def seed_accounts(conn, num_accounts: int = 120) -> list[dict[str, str | float]]:
    """Garante 120 contas bancárias cadastradas no core OLTP."""
    fake = Faker("pt_BR")
    fake.seed_instance(2026)
    rng = random.Random(2026)

    with conn.cursor() as cur:
        cur.execute("SELECT account_id, home_city, home_state, avg_ticket_brl FROM public.accounts")
        existing = cur.fetchall()
        if existing:
            return [
                {
                    "account_id": row[0],
                    "home_city": row[1],
                    "home_state": row[2],
                    "avg_ticket_brl": float(row[3]),
                }
                for row in existing
            ]

        accounts = []
        for idx in range(1, num_accounts + 1):
            city, state = rng.choice(BRAZIL_LOCATIONS)
            tier = rng.choice(["standard", "standard", "standard", "prime", "private"])
            avg_ticket = round(rng.uniform(80.0, 950.0), 2)
            acc_id = f"ACC-{idx:05d}"
            cur.execute(
                """
                INSERT INTO public.accounts (
                    account_id, holder_name, home_city, home_state, account_tier, avg_ticket_brl
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (account_id) DO NOTHING
                """,
                (acc_id, fake.name(), city, state, tier, avg_ticket),
            )
            accounts.append(
                {
                    "account_id": acc_id,
                    "home_city": city,
                    "home_state": state,
                    "avg_ticket_brl": avg_ticket,
                }
            )
        LOGGER.info("Seed inicial concluído: %d contas PIX criadas.", len(accounts))
        return accounts


def _insert_tx(
    cur,
    account_id: str,
    target_key: str,
    risk_tier: str,
    amount_brl: float,
    city: str,
    state: str,
    device_id: str,
) -> str:
    tx_id = f"PIX-{uuid.uuid4().hex[:14].upper()}"
    cur.execute(
        """
        INSERT INTO public.pix_transactions (
            tx_id, source_account_id, target_pix_key, target_risk_tier,
            amount_brl, origin_city, origin_state, device_id, tx_status, created_at_utc
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'settled', %s)
        """,
        (
            tx_id,
            account_id,
            target_key,
            risk_tier,
            round(amount_brl, 2),
            city,
            state,
            device_id,
            datetime.now(UTC),
        ),
    )
    return tx_id


def run_generator() -> None:
    cfg = load_config()
    conn = _connect_postgres(cfg)
    accounts = seed_accounts(conn)
    rng = random.Random()
    sleep_sec = 1.0 / max(cfg.events_per_sec, 0.2)
    tx_counter = 0

    LOGGER.info(
        "Simulador PIX ativo: ~%.1f eventos/s (taxa de cenários suspeitos=%.0f%%)",
        cfg.events_per_sec,
        cfg.fraud_rate * 100,
    )

    with conn.cursor() as cur:
        while True:
            acc = rng.choice(accounts)
            acc_id = str(acc["account_id"])
            home_city = str(acc["home_city"])
            home_state = str(acc["home_state"])
            device_id = f"DEV-{acc_id[-5:]}"

            if rng.random() < cfg.fraud_rate:
                scenario = rng.choice(["high_amount", "velocity_burst", "geo_jump", "risk_key"])
                if scenario == "high_amount":
                    amount = rng.uniform(cfg.high_amount_brl * 1.1, cfg.high_amount_brl * 3.2)
                    _insert_tx(
                        cur,
                        acc_id,
                        rng.choice(SUSPECT_PIX_KEYS),
                        "high",
                        amount,
                        home_city,
                        home_state,
                        device_id,
                    )
                    tx_counter += 1
                elif scenario == "velocity_burst":
                    for _ in range(cfg.velocity_max_tx):
                        _insert_tx(
                            cur,
                            acc_id,
                            f"dest.{rng.randint(100, 999)}@pix.br",
                            "medium",
                            rng.uniform(450.0, 2200.0),
                            home_city,
                            home_state,
                            device_id,
                        )
                        tx_counter += 1
                elif scenario == "geo_jump":
                    _insert_tx(
                        cur,
                        acc_id,
                        f"loja.{rng.randint(10, 99)}@pix.br",
                        "low",
                        rng.uniform(120.0, 700.0),
                        home_city,
                        home_state,
                        device_id,
                    )
                    other_city, other_state = rng.choice(
                        [loc for loc in BRAZIL_LOCATIONS if loc[1] != home_state]
                    )
                    _insert_tx(
                        cur,
                        acc_id,
                        rng.choice(SUSPECT_PIX_KEYS),
                        "medium",
                        rng.uniform(2500.0, 9500.0),
                        other_city,
                        other_state,
                        f"DEV-NEW-{rng.randint(1000, 9999)}",
                    )
                    tx_counter += 2
                else:
                    _insert_tx(
                        cur,
                        acc_id,
                        rng.choice(SUSPECT_PIX_KEYS),
                        "high",
                        rng.uniform(1800.0, 8900.0),
                        home_city,
                        home_state,
                        device_id,
                    )
                    tx_counter += 1
            else:
                amount = rng.uniform(12.0, float(acc["avg_ticket_brl"]) * 1.8)
                _insert_tx(
                    cur,
                    acc_id,
                    f"cliente.{rng.randint(1, 5000)}@pix.br",
                    "low",
                    amount,
                    home_city,
                    home_state,
                    device_id,
                )
                tx_counter += 1

            if tx_counter % 25 == 0:
                LOGGER.info("Total de transações PIX gravadas no PostgreSQL OLTP: %d", tx_counter)

            time.sleep(sleep_sec)


if __name__ == "__main__":
    run_generator()
