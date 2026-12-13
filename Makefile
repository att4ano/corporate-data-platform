.DEFAULT_GOAL := help
.NOTPARALLEL:
.PHONY: help run etl status audit analytics verify reset down

UP := docker compose up -d --build --wait && docker compose wait kafka-init
GENERATOR := uv run --python 3.12 --script generator/generate.py
GEN_ARGS := $(if $(DAYS),--days "$(DAYS)") $(if $(MOVEMENTS),--movements "$(MOVEMENTS)")
ETL := uv run --project etl python etl/run.py
ETL_ARGS := $(if $(SIZE),--size "$(SIZE)")
REPORT := uv run --project etl python etl/analytics.py

run:
	$(UP)
ifdef BATCH
	$(GENERATOR) increment --batch "$(BATCH)" --seed "$(or $(SEED),43)" $(GEN_ARGS)
else
	$(GENERATOR) initial $(if $(START_DATE),--start-date "$(START_DATE)") $(if $(SEED),--seed "$(SEED)") $(GEN_ARGS)
endif
	$(MAKE) etl

etl:
	$(ETL) extractor $(ETL_ARGS)
	$(ETL) publisher --once $(ETL_ARGS)
	$(ETL) consumer --once $(ETL_ARGS)

status:
	@docker compose exec -T postgres psql -U warehouse -d warehouse -v ON_ERROR_STOP=1 < etl/reporting/status.sql

audit:
	@$(REPORT) audit

analytics:
	@$(REPORT) analytics $(if $(QUERY),--query "$(QUERY)") $(if $(LIMIT),--limit "$(LIMIT)") \
	    $(if $(START),--start "$(START)") $(if $(END),--end "$(END)") $(if $(AS_OF),--as-of "$(AS_OF)") \
	    $(if $(WAREHOUSE),--warehouse "$(WAREHOUSE)") $(if $(PRODUCT),--product "$(PRODUCT)")

verify:
	@set -eu; \
	unset PGHOST PGDATABASE PGUSER PGPASSWORD POSTGRES_PASSWORD CLICKHOUSE_HOST CLICKHOUSE_USER KAFKA_BOOTSTRAP_SERVERS KAFKA_GROUP; \
	export COMPOSE_PROJECT_NAME="warehouse-verify-$$(date +%s)-$$$$" COMPOSE_FILE=docker-compose.yaml; \
	export PGPORT=55438 CLICKHOUSE_PORT=58124 CLICKHOUSE_NATIVE_PORT=59001 KAFKA_PORT=59093; \
	trap 'docker compose down -v' EXIT; \
	$(UP) && uv run --project etl python etl/verify.py

reset:
	$(UP)
	uv run --project etl python etl/reset.py

down:
	docker compose down
