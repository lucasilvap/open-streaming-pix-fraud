.PHONY: help up down ps logs status status-cdc clickhouse-stats alerts-tail test clean-volumes

help: ## Lista comandos operacionais do pipeline de streaming PIX
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

up: ## Constrói e sobe toda a stack de streaming em tempo real
	docker compose up -d --build

down: ## Encerra os containers preservando os volumes locais
	docker compose down

ps: ## Exibe o status e healthchecks dos serviços
	docker compose ps

logs: ## Acompanha logs do gerador PIX e motor de fraude em tempo real
	docker compose logs -f --tail=80 pix-generator stream-processor

status-cdc: ## Consulta o status do conector Debezium CDC (PostgreSQL WAL)
	curl -s http://localhost:8083/connectors/pix-postgres-cdc/status | python3 -m json.tool

clickhouse-stats: ## Exibe contagens, latência média e alertas no ClickHouse
	docker compose exec clickhouse clickhouse-client \
		--user $${CLICKHOUSE_USER:-pix_analytics} \
		--password $${CLICKHOUSE_PASSWORD:-pix_clickhouse_dev_pass} \
		--query "SELECT count() AS total_events, sum(is_fraud) AS fraud_events, round(avg(ingestion_latency_ms), 1) AS avg_latency_ms, round(sum(amount_brl), 2) AS total_brl FROM pix.pix_events FORMAT PrettyCompact"

alerts-tail: ## Mostra os 10 alertas de fraude mais recentes no ClickHouse
	docker compose exec clickhouse clickhouse-client \
		--user $${CLICKHOUSE_USER:-pix_analytics} \
		--password $${CLICKHOUSE_PASSWORD:-pix_clickhouse_dev_pass} \
		--query "SELECT event_time_utc, source_account_id, round(amount_brl, 2) AS amount_brl, risk_score, severity, rule_summary FROM pix.fraud_alerts ORDER BY event_time_utc DESC LIMIT 10 FORMAT PrettyCompact"

status: status-cdc clickhouse-stats ## Verifica o conector Debezium e métricas ao vivo no ClickHouse

test: ## Executa lint com Ruff e testes unitários com Pytest
	ruff check streaming tests && pytest -v

clean-volumes: ## Remove containers e volumes persistentes (apaga histórico local)
	docker compose down -v
