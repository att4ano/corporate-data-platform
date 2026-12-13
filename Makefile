.DEFAULT_GOAL := help
.NOTPARALLEL:
.PHONY: help up generate etl extractor publisher consumer run status staging trace quarantine audit analytics verify reset down

UP := docker compose up -d --build --wait
PSQL := docker compose exec -T postgres psql -U warehouse -d warehouse -v ON_ERROR_STOP=1
GENERATOR := uv run --python 3.12 --script generator/generate.py
GEN_ARGS := $(if $(DAYS),--days "$(DAYS)") $(if $(MOVEMENTS),--movements "$(MOVEMENTS)") \
            $(if $(INVALID),--invalid "$(INVALID)")
ETL := uv run --project etl python etl/run.py
ETL_ARGS := $(if $(SIZE),--size "$(SIZE)")
REPORT := uv run --project etl python etl/analytics.py

help:
	@printf '%s\n' \
	    'make up                Запустить сервисы и Kafka UI' \
	    'make generate          Создать данные в PostgreSQL' \
	    'make generate BATCH=1  Добавить порцию в PostgreSQL (затем BATCH=2 и т. д.)' \
	    'make generate INVALID=3 Добавить к порции 3 ошибочные строки для проверки ETL' \
	    'make etl               Перенести изменения через Kafka в ClickHouse' \
	    'make extractor         Извлечь данные и проверить их' \
	    'make publisher         Отправить проверенные события в Kafka' \
	    'make consumer          Записать события в ClickHouse и обновить витрины' \
	    'make run               Выполнить generate и etl по очереди' \
	    'make status            Показать партии и число попыток' \
	    'make staging           Показать статусы и примеры движений последней партии (LIMIT=3 на статус)' \
	    'make trace MOVEMENT=1  Проследить движение от staging до факта и витрин после ETL' \
	    'make quarantine        Показать отклонённые строки и причины' \
	    'make audit             Сверить источник, факты и витрины' \
	    'make analytics         Показать отчёты' \
	    'make verify            Запустить проверки на временном стенде' \
	    'make down              Остановить сервисы с сохранением данных' \
	    'make reset             Удалить данные проекта, сохранив структуру'

up:
	$(UP)
	@echo "Kafka UI  http://127.0.0.1:$(or $(KAFKA_UI_PORT),8080)"

run: generate etl

generate:
ifdef BATCH
	$(GENERATOR) increment --batch "$(BATCH)" --seed "$(or $(SEED),43)" $(GEN_ARGS)
else
	$(GENERATOR) initial $(if $(START_DATE),--start-date "$(START_DATE)") $(if $(SEED),--seed "$(SEED)") $(GEN_ARGS)
endif

etl: extractor publisher consumer

extractor:
	$(ETL) extractor $(ETL_ARGS)

publisher:
	$(ETL) publisher --once $(ETL_ARGS)

consumer:
	$(ETL) consumer --once $(ETL_ARGS)

status:
	@$(PSQL) < etl/reporting/status.sql

staging:
	@$(PSQL) -q -v sample_limit="$(or $(LIMIT),3)" < etl/reporting/staging.sql

trace:
	@$(REPORT) trace --movement "$(or $(MOVEMENT),1)"

quarantine:
	@$(PSQL) < etl/reporting/quarantine.sql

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
	$(UP) postgres clickhouse kafka && docker compose run --rm --no-deps kafka-init && uv run --project etl python etl/verify.py

reset:
	uv run --project etl python etl/reset.py

down:
	docker compose down
