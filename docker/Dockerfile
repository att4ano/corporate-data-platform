FROM ghcr.io/pressly/goose:v3.30.2 AS goose

FROM postgres:17-bookworm AS postgres
COPY --from=goose /usr/local/bin/goose /usr/local/bin/goose
COPY --chmod=755 start-with-migrations /usr/local/bin/
ENTRYPOINT ["start-with-migrations", "postgres", "docker-entrypoint.sh"]
CMD ["postgres"]

FROM clickhouse/clickhouse-server:26.3 AS clickhouse
COPY --from=goose /usr/local/bin/goose /usr/local/bin/goose
COPY --chmod=755 start-with-migrations /usr/local/bin/
ENTRYPOINT ["start-with-migrations", "clickhouse", "/entrypoint.sh"]
