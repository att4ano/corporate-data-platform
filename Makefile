.DEFAULT_GOAL := help
.NOTPARALLEL:
.PHONY: help run up down ps logs migrate generate increment etl extractor publisher consumer \
        publisher-live consumer-live status cleanup verify

COMPOSE := docker compose
UP := $(COMPOSE) up -d --build --wait && $(COMPOSE) wait kafka-init
PSQL := $(COMPOSE) exec -T postgres psql -U warehouse -d warehouse -v ON_ERROR_STOP=1
GENERATOR := uv run --python 3.12 --script generator/generate.py
GEN_ARGS := $(if $(DAYS),--days "$(DAYS)") $(if $(MOVEMENTS),--movements "$(MOVEMENTS)")
ETL := uv run --project etl python etl/run.py
ETL_ARGS := $(if $(SIZE),--size "$(SIZE)")

help:
	@awk -F: '/^[a-z-]+:/ {print "  make " $$1}' Makefile
	@printf '\n  make run DAYS=30 MOVEMENTS=5000\n  make run BATCH=1 SEED=43\n  make etl SIZE=1000\n'

run: up $(if $(BATCH),increment,generate) etl

up:
	$(UP)

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs --tail=100 -f $(SERVICE)

migrate:
	$(COMPOSE) restart postgres clickhouse
	$(COMPOSE) up -d --wait postgres clickhouse

generate:
	$(GENERATOR) initial $(if $(START_DATE),--start-date "$(START_DATE)") $(if $(SEED),--seed "$(SEED)") $(GEN_ARGS)

increment:
	@test -n "$(BATCH)" || { echo 'Укажите номер порции, например make increment BATCH=1' >&2; exit 2; }
	$(GENERATOR) increment --batch "$(BATCH)" --seed "$(or $(SEED),43)" $(GEN_ARGS)

etl: extractor publisher consumer

extractor:
	$(ETL) extractor $(ETL_ARGS)

publisher:
	$(ETL) publisher --once $(ETL_ARGS)

consumer:
	$(ETL) consumer --once $(ETL_ARGS)

publisher-live:
	$(ETL) publisher $(ETL_ARGS)

consumer-live:
	$(ETL) consumer $(ETL_ARGS)

status:
	$(PSQL) -c 'SELECT batch_id, status, rows_read, rows_rejected, rows_published, rows_loaded, failed_stage, error_message FROM etl.batch_log ORDER BY started_at DESC LIMIT 10'

cleanup:
	$(PSQL) < etl/maintenance/cleanup.sql

verify:
	@set -eu; \
	unset PGHOST PGDATABASE PGUSER PGPASSWORD POSTGRES_PASSWORD CLICKHOUSE_HOST CLICKHOUSE_USER KAFKA_BOOTSTRAP_SERVERS KAFKA_GROUP; \
	export COMPOSE_PROJECT_NAME="warehouse-verify-$$(date +%s)-$$$$" COMPOSE_FILE=docker-compose.yaml; \
	export PGPORT=55438 CLICKHOUSE_PORT=58124 CLICKHOUSE_NATIVE_PORT=59001 KAFKA_PORT=59093; \
	trap '$(COMPOSE) down -v' EXIT; \
	$(UP) && uv run --project etl python etl/verify.py

.PHONY: analytics benchmark audit plans trace attempts
REPORT := uv run --project etl python etl/analytics.py
PERIOD := $(if $(START),--start "$(START)") $(if $(END),--end "$(END)")

analytics:
	@$(REPORT) analytics $(PERIOD) $(if $(QUERY),--query "$(QUERY)") $(if $(LIMIT),--limit "$(LIMIT)") \
	    $(if $(AS_OF),--as-of "$(AS_OF)") $(if $(WAREHOUSE),--warehouse "$(WAREHOUSE)") $(if $(PRODUCT),--product "$(PRODUCT)")

benchmark:
	@$(REPORT) benchmark $(PERIOD)

plans:
	@$(REPORT) plans

audit:
	@$(REPORT) audit

trace:
	@$(REPORT) trace $(if $(MOVEMENT),--movement "$(MOVEMENT)")

attempts:
	$(PSQL) -c 'SELECT * FROM etl.run_log ORDER BY run_id DESC LIMIT 15'
