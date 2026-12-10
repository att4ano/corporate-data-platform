# corporate-data-platform
Лабораторная работа №2, Корпоративные платформы данных, ИТМО

## Запуск баз и миграций

Для первого запуска выполните команду в корне проекта.

```sh
docker compose up -d --build --wait
```

Команда собирает два образа с Goose и запускает PostgreSQL и ClickHouse. При каждом старте контейнера Goose подключается к его базе и применяет новые SQL-файлы по порядку номеров. Состояние хранится в таблицах `public.goose_db_version` в PostgreSQL и `dwh.goose_db_version` в ClickHouse. Статус `healthy` означает, что база отвечает и все миграции применены. При ошибке текст SQL-ошибки доступен через `docker compose logs postgres` или `docker compose logs clickhouse`.

| Сервис | База и объекты | Каталог миграций |
|---|---|---|
| PostgreSQL | База `warehouse`, схемы `oltp`, `stg` и `etl` | `migrations/postgres/` |
| ClickHouse | Измерения и факты в `dwh`, дневные витрины в `mart` | `migrations/clickhouse/` |

Для изменения схемы добавьте в соответствующий каталог файл вида `NNNNN_description.sql` со следующим свободным номером и директивой `-- +goose Up`. В ClickHouse первой строкой укажите `-- +goose NO TRANSACTION` и пишите SQL с учётом возможного повтора после частичного сбоя. PostgreSQL выполняет каждый файл в транзакции. Уже применённые миграции оставляйте в исходном виде.

Если контейнеры уже работают, новые файлы доступны через смонтированный каталог. Для применения изменений, например в PostgreSQL, перезапустите сервис и дождитесь его готовности.

```sh
docker compose restart postgres
docker compose up -d --wait postgres
```

Для ClickHouse используйте имя сервиса `clickhouse`. При обычном `docker compose down` и следующем `up` данные и история версий сохраняются в именованных томах.
