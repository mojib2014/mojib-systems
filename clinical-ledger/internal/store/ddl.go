package store

import (
	"fmt"

	"github.com/jackc/pgx/v5"
)

func readModelDDL(schema string) string {
	tbl := pgx.Identifier{schema, "adverse_events"}.Sanitize()
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    aggregate_id      TEXT PRIMARY KEY,
    trial_id          TEXT NOT NULL,
    subject_id        TEXT NOT NULL,
    term              TEXT NOT NULL,
    severity          TEXT NOT NULL,
    status            TEXT NOT NULL,
    onset_date        DATE NOT NULL,
    reporter          TEXT NOT NULL,
    notes_redacted    TEXT NOT NULL,
    last_event_id     TEXT NOT NULL,
    last_occurred_at  TIMESTAMPTZ NOT NULL,
    last_offset       BIGINT NOT NULL,
    version           BIGINT NOT NULL DEFAULT 1,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);`, tbl)
}

func ddlStatements() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS processed_events (
			event_id     TEXT PRIMARY KEY,
			processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
		);`,
		`CREATE INDEX IF NOT EXISTS processed_events_processed_at_idx
			ON processed_events (processed_at);`,
		`CREATE TABLE IF NOT EXISTS event_log (
			event_id        TEXT PRIMARY KEY,
			kafka_partition INT NOT NULL,
			kafka_offset    BIGINT NOT NULL,
			event_type      TEXT NOT NULL,
			schema_version  INT NOT NULL,
			aggregate_id    TEXT NOT NULL,
			occurred_at     TIMESTAMPTZ NOT NULL,
			projected_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
			actor           TEXT NOT NULL,
			payload         JSONB NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS event_log_aggregate_idx
			ON event_log (aggregate_id, occurred_at);`,
		`CREATE INDEX IF NOT EXISTS event_log_projected_idx
			ON event_log (projected_at);`,
		`CREATE TABLE IF NOT EXISTS projection_state (
			id            INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			active_schema TEXT NOT NULL DEFAULT 'projection_a'
				CHECK (active_schema IN ('projection_a','projection_b')),
			last_offset   BIGINT NOT NULL DEFAULT -1,
			last_event_at TIMESTAMPTZ,
			updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
		);`,
		`INSERT INTO projection_state (id, active_schema, last_offset)
			VALUES (1, 'projection_a', -1)
			ON CONFLICT (id) DO NOTHING;`,
		`CREATE SCHEMA IF NOT EXISTS projection_a;`,
		`CREATE SCHEMA IF NOT EXISTS projection_b;`,
		readModelDDL("projection_a"),
		readModelDDL("projection_b"),
	}
}
