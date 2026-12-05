// Package store owns the Postgres append-only audit log, the consumer dedup
// ledger and the blue-green read-model schemas.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// projectionLockKey serialises live projection batches and the rebuild swap.
const projectionLockKey int64 = 0x4C4544474552 // "LEDGER"

// ErrNotCaughtUp means a rebuild asked to swap before it reached the live offset.
var ErrNotCaughtUp = errors.New("rebuild has not caught up to the live projection")

// Store is a thin, auditable wrapper around a Postgres pool.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to Postgres and verifies the connection.
func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	cfg.MaxConns = 8
	cfg.MinConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

// Ping checks connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate applies the idempotent schema.
func (s *Store) Migrate(ctx context.Context) error {
	for _, stmt := range ddlStatements() {
		if _, err := s.pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	return nil
}

// State is the current projection pointer and offset watermark.
type State struct {
	ActiveSchema string     `json:"activeSchema"`
	LastOffset   int64      `json:"lastOffset"`
	LastEventAt  *time.Time `json:"lastEventAt,omitempty"`
	UpdatedAt    time.Time  `json:"updatedAt"`
}

// ProjectionState returns the live projection state.
func (s *Store) ProjectionState(ctx context.Context) (State, error) {
	var st State
	var lastEventAt *time.Time
	err := s.pool.QueryRow(ctx,
		`SELECT active_schema, last_offset, last_event_at, updated_at
		   FROM projection_state WHERE id = 1`).
		Scan(&st.ActiveSchema, &st.LastOffset, &lastEventAt, &st.UpdatedAt)
	st.LastEventAt = lastEventAt
	return st, err
}

// ActiveSchema returns the schema readers should query right now.
func (s *Store) ActiveSchema(ctx context.Context) (string, error) {
	var active string
	err := s.pool.QueryRow(ctx, `SELECT active_schema FROM projection_state WHERE id = 1`).Scan(&active)
	return active, err
}

// ReadModel is one projected adverse event.
type ReadModel struct {
	AggregateID    string    `json:"aggregateId"`
	TrialID        string    `json:"trialId"`
	SubjectID      string    `json:"subjectId"`
	Term           string    `json:"term"`
	Severity       string    `json:"severity"`
	Status         string    `json:"status"`
	OnsetDate      string    `json:"onsetDate"`
	Reporter       string    `json:"reporter"`
	NotesRedacted  string    `json:"notesRedacted"`
	LastEventID    string    `json:"lastEventId"`
	LastOccurredAt time.Time `json:"lastOccurredAt"`
	LastOffset     int64     `json:"lastOffset"`
	Version        int64     `json:"version"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

func scanReadModel(row pgx.Row) (ReadModel, error) {
	var m ReadModel
	var onset time.Time
	err := row.Scan(&m.AggregateID, &m.TrialID, &m.SubjectID, &m.Term, &m.Severity,
		&m.Status, &onset, &m.Reporter, &m.NotesRedacted, &m.LastEventID,
		&m.LastOccurredAt, &m.LastOffset, &m.Version, &m.UpdatedAt)
	m.OnsetDate = onset.Format("2006-01-02")
	return m, err
}

// ListAdverseEvents returns the most recent projected events.
func (s *Store) ListAdverseEvents(ctx context.Context, active string, limit int) ([]ReadModel, error) {
	if err := validateSchema(active); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	tbl := pgx.Identifier{active, "adverse_events"}.Sanitize()
	rows, err := s.pool.Query(ctx, fmt.Sprintf(
		`SELECT aggregate_id, trial_id, subject_id, term, severity, status, onset_date,
		        reporter, notes_redacted, last_event_id, last_occurred_at, last_offset,
		        version, updated_at
		   FROM %s ORDER BY last_occurred_at DESC LIMIT $1`, tbl), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ReadModel
	for rows.Next() {
		m, err := scanReadModel(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// GetAdverseEvent returns one projected aggregate.
func (s *Store) GetAdverseEvent(ctx context.Context, active, aggregateID string) (ReadModel, error) {
	if err := validateSchema(active); err != nil {
		return ReadModel{}, err
	}
	tbl := pgx.Identifier{active, "adverse_events"}.Sanitize()
	return scanReadModel(s.pool.QueryRow(ctx, fmt.Sprintf(
		`SELECT aggregate_id, trial_id, subject_id, term, severity, status, onset_date,
		        reporter, notes_redacted, last_event_id, last_occurred_at, last_offset,
		        version, updated_at
		   FROM %s WHERE aggregate_id = $1`, tbl), aggregateID))
}

// AuditEvent is the redacted audit projection of one event.
type AuditEvent struct {
	EventID        string          `json:"eventId"`
	EventType      string          `json:"eventType"`
	SchemaVersion  int             `json:"schemaVersion"`
	AggregateID    string          `json:"aggregateId"`
	OccurredAt     time.Time       `json:"occurredAt"`
	ProjectedAt    time.Time       `json:"projectedAt"`
	Actor          string          `json:"actor"`
	Payload        json.RawMessage `json:"payload"`
	KafkaPartition int32           `json:"kafkaPartition"`
	KafkaOffset    int64           `json:"kafkaOffset"`
}

// GetEventLog returns one audit event by id.
func (s *Store) GetEventLog(ctx context.Context, eventID string) (AuditEvent, error) {
	var a AuditEvent
	err := s.pool.QueryRow(ctx,
		`SELECT event_id, event_type, schema_version, aggregate_id, occurred_at,
		        projected_at, actor, payload, kafka_partition, kafka_offset
		   FROM event_log WHERE event_id = $1`, eventID).
		Scan(&a.EventID, &a.EventType, &a.SchemaVersion, &a.AggregateID, &a.OccurredAt,
			&a.ProjectedAt, &a.Actor, &a.Payload, &a.KafkaPartition, &a.KafkaOffset)
	return a, err
}

// Counts returns row counts used by benchmarks and tests.
type Counts struct {
	EventLog        int64 `json:"eventLog"`
	ProcessedEvents int64 `json:"processedEvents"`
	ProjectionA     int64 `json:"projectionA"`
	ProjectionB     int64 `json:"projectionB"`
}

// Counts returns the current table counts.
func (s *Store) Counts(ctx context.Context) (Counts, error) {
	var c Counts
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM event_log`).Scan(&c.EventLog); err != nil {
		return c, err
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM processed_events`).Scan(&c.ProcessedEvents); err != nil {
		return c, err
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM projection_a.adverse_events`).Scan(&c.ProjectionA); err != nil {
		return c, err
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM projection_b.adverse_events`).Scan(&c.ProjectionB); err != nil {
		return c, err
	}
	return c, nil
}

// LatencyStats is the e2e projection latency distribution for a time window.
type LatencyStats struct {
	Count int64   `json:"count"`
	P50   float64 `json:"p50Ms"`
	P95   float64 `json:"p95Ms"`
	P99   float64 `json:"p99Ms"`
	Max   float64 `json:"maxMs"`
}

// ProjectionLatency computes e2e latency from occurred_at to projected_at.
func (s *Store) ProjectionLatency(ctx context.Context, since time.Time) (LatencyStats, error) {
	var st LatencyStats
	err := s.pool.QueryRow(ctx, `
		SELECT count(*),
		       COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (projected_at - occurred_at)) * 1000), 0),
		       COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (projected_at - occurred_at)) * 1000), 0),
		       COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (projected_at - occurred_at)) * 1000), 0),
		       COALESCE(max(EXTRACT(EPOCH FROM (projected_at - occurred_at)) * 1000), 0)
		  FROM event_log WHERE projected_at >= $1`, since).
		Scan(&st.Count, &st.P50, &st.P95, &st.P99, &st.Max)
	return st, err
}

// ResetAll truncates the audit and projection tables and resets the pointer.
// It is used by benchmarks and integration tests, never by the live service.
func (s *Store) ResetAll(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	stmts := []string{
		`TRUNCATE event_log, processed_events`,
		`TRUNCATE projection_a.adverse_events, projection_b.adverse_events`,
		`UPDATE projection_state SET active_schema='projection_a', last_offset=-1,
		        last_event_at=NULL, updated_at=now() WHERE id=1`,
	}
	for _, stmt := range stmts {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// CleanupDedup removes dedup rows older than ttl.
func (s *Store) CleanupDedup(ctx context.Context, ttl time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM processed_events WHERE processed_at < now() - make_interval(secs => $1)`,
		ttl.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func validateSchema(schema string) error {
	if schema != "projection_a" && schema != "projection_b" {
		return fmt.Errorf("invalid projection schema %q", schema)
	}
	return nil
}

// CreateDatabase creates dbName if it does not exist. adminDSN must connect to
// an existing database on the same server.
func CreateDatabase(ctx context.Context, adminDSN, dbName string) error {
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, dbName).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	_, err = conn.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{dbName}.Sanitize())
	return err
}

// WithDatabase rewrites the database name in a Postgres URL.
// DropDatabase removes a database. Callers must close all connections first.
func DropDatabase(ctx context.Context, adminDSN, dbName string) error {
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, `DROP DATABASE IF EXISTS `+pgx.Identifier{dbName}.Sanitize())
	return err
}

func WithDatabase(dsn, db string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}
	u.Path = "/" + db
	return u.String()
}
