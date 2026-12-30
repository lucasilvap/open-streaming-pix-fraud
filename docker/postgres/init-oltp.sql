-- Schema OLTP transacional do Core Bancário PIX preparado para Debezium CDC (WAL)

CREATE TABLE IF NOT EXISTS public.accounts (
    account_id VARCHAR(32) PRIMARY KEY,
    holder_name VARCHAR(120) NOT NULL,
    home_city VARCHAR(80) NOT NULL,
    home_state CHAR(2) NOT NULL,
    account_tier VARCHAR(20) NOT NULL DEFAULT 'standard',
    avg_ticket_brl DOUBLE PRECISION NOT NULL DEFAULT 350.0,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.pix_transactions (
    tx_id VARCHAR(40) PRIMARY KEY,
    source_account_id VARCHAR(32) NOT NULL REFERENCES public.accounts(account_id),
    target_pix_key VARCHAR(120) NOT NULL,
    target_risk_tier VARCHAR(16) NOT NULL DEFAULT 'low',
    amount_brl DOUBLE PRECISION NOT NULL CHECK (amount_brl > 0),
    origin_city VARCHAR(80) NOT NULL,
    origin_state CHAR(2) NOT NULL,
    device_id VARCHAR(40) NOT NULL,
    tx_status VARCHAR(20) NOT NULL DEFAULT 'settled',
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- REPLICA IDENTITY FULL garante envio do estado anterior e atual no WAL lógico
ALTER TABLE public.accounts REPLICA IDENTITY FULL;
ALTER TABLE public.pix_transactions REPLICA IDENTITY FULL;

CREATE INDEX IF NOT EXISTS idx_pix_tx_created_at ON public.pix_transactions (created_at_utc DESC);
CREATE INDEX IF NOT EXISTS idx_pix_tx_source_account ON public.pix_transactions (source_account_id);
