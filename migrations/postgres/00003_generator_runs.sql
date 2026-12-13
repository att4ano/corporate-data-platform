-- +goose Up
CREATE SCHEMA generator;

CREATE TABLE generator.run (
    batch_no integer PRIMARY KEY CHECK (batch_no >= 0),
    seed bigint NOT NULL,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL CHECK (ends_at > starts_at),
    target_rows bigint NOT NULL CHECK (target_rows > 0),
    rows_done bigint NOT NULL DEFAULT 0 CHECK (rows_done BETWEEN 0 AND target_rows)
);
