.DEFAULT_GOAL := help
# Each stage consumes the previous stage's output, even with make -j.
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

help: ## Показать команды и примеры
	@awk 'BEGIN {FS = ":.*## "} /^[a-z-]+:.*## / {printf "  make %-16s %s\n", $$1, $$2}' Makefile
	@printf '\n  make run DAYS=30 MOVEMENTS=5000\n  make run BATCH=1 SEED=43\n  make etl SIZE=1000\n'

run: up $(if $(BATCH),increment,generate) etl ## Запустить сервисы, генерацию и ETL. Для инкремента укажите BATCH

up: ## Запустить PostgreSQL, ClickHouse и Kafka, дождаться создания топиков
	$(UP)

down: ## Остановить сервисы с сохранением данных
	$(COMPOSE) down

ps: ## Показать состояние контейнеров
	$(COMPOSE) ps -a

logs: ## Следить за логами всех сервисов или одного, например SERVICE=kafka
	$(COMPOSE) logs --tail=100 -f $(SERVICE)

migrate: ## Перезапустить базы и дождаться применения миграций
	$(COMPOSE) restart postgres clickhouse
	$(COMPOSE) up -d --wait postgres clickhouse

generate: ## Создать первичную историю. Параметры START_DATE, DAYS, MOVEMENTS, SEED
	$(GENERATOR) initial $(if $(START_DATE),--start-date "$(START_DATE)") $(if $(SEED),--seed "$(SEED)") $(GEN_ARGS)

increment: ## Добавить порцию в PostgreSQL. Укажите BATCH=1, затем BATCH=2 и т. д.
	@test -n "$(BATCH)" || { echo 'Укажите номер порции, например make increment BATCH=1' >&2; exit 2; }
	$(GENERATOR) increment --batch "$(BATCH)" --seed "$(or $(SEED),43)" $(GEN_ARGS)

etl: extractor publisher consumer ## Провести одну партию через все этапы ETL

extractor: ## Извлечь и проверить данные
	$(ETL) extractor $(ETL_ARGS)

publisher: ## Опубликовать одну партию в Kafka
	$(ETL) publisher --once $(ETL_ARGS)

consumer: ## Загрузить одну партию в ClickHouse и обновить витрины
	$(ETL) consumer --once $(ETL_ARGS)

publisher-live: ## Запустить Publisher непрерывно
	$(ETL) publisher $(ETL_ARGS)

consumer-live: ## Запустить Consumer непрерывно
	$(ETL) consumer $(ETL_ARGS)

status: ## Показать последние 10 партий ETL
	$(PSQL) -c 'SELECT batch_id, status, rows_read, rows_rejected, rows_published, rows_loaded, failed_stage, error_message FROM etl.batch_log ORDER BY started_at DESC LIMIT 10'

cleanup: ## Удалить из staging завершённые партии старше 30 дней
	$(PSQL) < etl/maintenance/cleanup.sql

verify: ## Проверить ETL на отдельном временном стенде
	@set -eu; \
	unset PGHOST PGDATABASE PGUSER PGPASSWORD POSTGRES_PASSWORD CLICKHOUSE_HOST CLICKHOUSE_USER KAFKA_BOOTSTRAP_SERVERS KAFKA_GROUP; \
	export COMPOSE_PROJECT_NAME="warehouse-verify-$$(date +%s)-$$$$" COMPOSE_FILE=docker-compose.yaml; \
	export PGPORT=55438 CLICKHOUSE_PORT=58124 CLICKHOUSE_NATIVE_PORT=59001 KAFKA_PORT=59093; \
	trap '$(COMPOSE) down -v' EXIT; \
	$(UP) && uv run --project etl python etl/verify.py

.PHONY: analytics benchmark audit plans trace attempts
REPORT := uv run --project etl python etl/analytics.py
PERIOD := $(if $(START),--start "$(START)") $(if $(END),--end "$(END)")

analytics: ## Выполнить 10 запросов ClickHouse или один QUERY=1..10
	@$(REPORT) analytics $(PERIOD) $(if $(QUERY),--query "$(QUERY)") $(if $(LIMIT),--limit "$(LIMIT)") \
	    $(if $(AS_OF),--as-of "$(AS_OF)") $(if $(WAREHOUSE),--warehouse "$(WAREHOUSE)") $(if $(PRODUCT),--product "$(PRODUCT)")

benchmark: ## Сверить и измерить запросы 1, 5 и 7 после ETL
	@$(REPORT) benchmark $(PERIOD)

plans: ## Сравнить планы отбора ключей двух последних типов инкремента
	@$(REPORT) plans

audit: ## Сверить источник, DWH, обороты и остатки
	@$(REPORT) audit

trace: ## Проследить движение MOVEMENT=1 от staging до витрины
	@$(REPORT) trace $(if $(MOVEMENT),--movement "$(MOVEMENT)")

attempts: ## Показать последние попытки, включая ошибки до восстановления
	$(PSQL) -c 'SELECT * FROM etl.run_log ORDER BY run_id DESC LIMIT 15'
