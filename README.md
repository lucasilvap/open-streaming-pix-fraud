# Open Streaming PIX Fraud (WAL CDC + Real-Time OLAP)

Pipeline 100% open source e containerizado para **detecção de fraude em transações PIX em tempo real**, utilizando **Change Data Capture (CDC) real via WAL do PostgreSQL**, broker compatível com Kafka sem ZooKeeper, processamento stateful com janelas deslizantes, banco analítico colunar sub-segundo e dashboard ao vivo auto-provisionado.

## Arquitetura

```mermaid
flowchart LR
    GEN["PIX Generator (Python)"] -->|INSERT contínuo| PG[("PostgreSQL 16 OLTP (WAL Logical)")]
    PG -->|pgoutput WAL| DBZ["Debezium Connect 2.7"]
    DBZ -->|pix.public.pix_transactions| RP["Redpanda (Kafka API)"]
    RP -->|Console UI| RPC["Redpanda Console :8085"]
    RP -->|Consumer Group| PROC["Stateful Fraud Engine (Python)"]
    PROC -->|pix.fraud.alerts| RP
    PROC -->|Batch Insert 1s| CH[("ClickHouse 24.8 OLAP + MV 1m")]
    CH -->|SQL Sub-segundo| GRAF["Grafana 11 Live Radar :3002"]
```

## Stack Open Source

| Camada | Ferramenta | Papel na Arquitetura | Porta Local |
| :--- | :--- | :--- | :--- |
| Banco OLTP | **PostgreSQL 16** | Core bancário com `wal_level=logical` e `REPLICA IDENTITY FULL` | `5434` |
| CDC Real (WAL) | **Debezium Connect 2.7** | Lê o log de transações (`pgoutput`) sem polling na tabela | `8083` |
| Streaming Broker | **Redpanda v24.2** | Broker compatível com Kafka em C++ (leve e sem ZooKeeper) | `19092` |
| Streaming UI | **Redpanda Console** | Inspeção visual de tópicos CDC, alertas e consumer lag | `8085` |
| Stream Processing | **Python Stateful Engine** | Avalia regras em janelas deslizantes de 60s e 5 min por conta | Interno |
| Real-Time OLAP | **ClickHouse 24.8** | `MergeTree` para eventos/alertas + `SummingMergeTree` via Materialized View | `8123` |
| Observabilidade / BI | **Grafana 11** | Datasource ClickHouse e dashboard ao vivo (refresh 5s) auto-provisionados | `3002` |

## Regras de Detecção de Fraude (Motor Stateful)

| Regra | Condição | Score | Severidade Mínima |
| :--- | :--- | :--- | :--- |
| `HIGH_AMOUNT_ANOMALY` | Valor da transação `>= R$ 15.000,00` | `+55` | `HIGH` |
| `HIGH_RISK_TARGET_KEY` | Chave PIX destino marcada na lista de risco `high` | `+50` | `HIGH` |
| `VELOCITY_BURST_60S` | `>= 4` transações da mesma conta em janela deslizante de `60s` | `+50` | `HIGH` |
| `IMPOSSIBLE_GEO_JUMP` | Mudança de UF da mesma conta em menos de `5 minutos` | `+60` | `HIGH` |

Transações com score acumulado `>= 50` geram alerta imediato no tópico `pix.fraud.alerts` do Redpanda e são gravadas em `pix.fraud_alerts` no ClickHouse. Scores `>= 85` recebem severidade `CRITICAL`.

## Como Executar

1. Prepare o arquivo de ambiente:
```bash
cp .env.example .env
```

2. Suba a stack completa:
```bash
make up
```

3. Acompanhe o fluxo ao vivo nos painéis:
- **Grafana Real-Time Radar:** http://localhost:3002 (`admin` / `grafana_dev_pass`)
- **Redpanda Console (Tópicos CDC e Alertas):** http://localhost:8085
- **Debezium REST API:** http://localhost:8083/connectors/pix-postgres-cdc/status
- **ClickHouse HTTP:** http://localhost:8123/ping

4. Comandos úteis:
```bash
make status   # Verifica status do conector Debezium e contagens no ClickHouse
make logs     # Acompanha os logs do gerador PIX e do motor de fraude
make test     # Executa lint Ruff e testes unitários com Pytest
make down     # Encerra os containers preservando os volumes
```

## Estrutura do Projeto

```text
open-streaming-pix-fraud/
├── docker/
│   ├── Dockerfile
│   ├── clickhouse/init-clickhouse.sql
│   ├── debezium/pix-connector.json
│   ├── grafana/
│   │   ├── dashboards/pix-fraud-realtime.json
│   │   └── provisioning/
│   └── postgres/init-oltp.sql
├── streaming/
│   ├── config.py
│   ├── fraud_rules.py
│   ├── generator.py
│   └── processor.py
├── tests/
│   ├── test_fraud_rules.py
│   └── test_processor.py
├── .github/workflows/ci.yml
├── docker-compose.yml
├── Makefile
└── pyproject.toml
```

## Licença

Distribuído sob a licença MIT. Consulte o arquivo [LICENSE](LICENSE).
