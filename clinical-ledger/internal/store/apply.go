package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
)

// Item is one validated, decoded and redacted event ready to be applied.
type Item struct {
	EventID         string
	EventType       string
	SchemaVersion   int
	AggregateID     string
	OccurredAt      time.Time
	Actor           string
	Partition       int32
	Offset          int64
	Payload         []byte
	Reported        *event.Reported
	SeverityChanged *event.SeverityChanged
}

// ApplyResult reports what happened to a batch.
type ApplyResult struct {
	Applied    int `json:"applied"`
	Duplicates int `json:"duplicates"`
}

// ApplyBatch applies valid events exactly once: the dedup insert, the audit row
// and the read-model mutation all commit together. It also advances the live
// projection watermark and takes the advisory lock that serialises rebuild swaps.
func (s *Store) ApplyBatch(ctx context.Context, items []Item, lastOffset int64) (ApplyResult, error) {
	var res ApplyResult
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, projectionLockKey); err != nil {
		return res, fmt.Errorf("advisory lock: %w", err)
	}
	var active string
	if err := tx.QueryRow(ctx,
		`SELECT active_schema FROM projection_state WHERE id = 1 FOR UPDATE`).Scan(&active); err != nil {
		return res, fmt.Errorf("read active schema: %w", err)
	}

	var maxOccurred *time.Time
	for _, it := range items {
		tag, err := tx.Exec(ctx,
			`INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, it.EventID)
		if err != nil {
			return res, fmt.Errorf("dedup insert %s: %w", it.EventID, err)
		}
		if tag.RowsAffected() == 0 {
			res.Duplicates++
			continue
		}
		if err := insertEventLog(ctx, tx, it); err != nil {
			return res, err
		}
		if err := applyReadModel(ctx, tx, active, it); err != nil {
			return res, err
		}
		res.Applied++
		if maxOccurred == nil || it.OccurredAt.After(*maxOccurred) {
			t := it.OccurredAt
			maxOccurred = &t
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE projection_state
		   SET last_offset = GREATEST(last_offset, $1),
		       last_event_at = COALESCE($2, last_event_at),
		       updated_at = now()
		 WHERE id = 1`, lastOffset, maxOccurred); err != nil {
		return res, fmt.Errorf("advance projection state: %w", err)
	}
	return res, tx.Commit(ctx)
}

// ApplyRebuildBatch writes to the inactive schema during a rebuild. It does not
// touch the live dedup ledger; the read-model upserts are idempotent by offset.
func (s *Store) ApplyRebuildBatch(ctx context.Context, schema string, items []Item) (int, error) {
	if err := validateSchema(schema); err != nil {
		return 0, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	applied := 0
	for _, it := range items {
		if err := insertEventLog(ctx, tx, it); err != nil {
			return applied, err
		}
		if err := applyReadModel(ctx, tx, schema, it); err != nil {
			return applied, err
		}
		applied++
	}
	return applied, tx.Commit(ctx)
}

func insertEventLog(ctx context.Context, tx pgx.Tx, it Item) error {
	payload := it.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO event_log
			(event_id, kafka_partition, kafka_offset, event_type, schema_version,
			 aggregate_id, occurred_at, actor, payload)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb)
		ON CONFLICT (event_id) DO NOTHING`,
		it.EventID, it.Partition, it.Offset, it.EventType, it.SchemaVersion,
		it.AggregateID, it.OccurredAt, it.Actor, string(payload))
	if err != nil {
		return fmt.Errorf("event_log insert %s: %w", it.EventID, err)
	}
	return nil
}

func applyReadModel(ctx context.Context, tx pgx.Tx, schema string, it Item) error {
	tbl := pgx.Identifier{schema, "adverse_events"}.Sanitize()
	switch {
	case it.Reported != nil:
		r := *it.Reported
		_, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(aggregate_id, trial_id, subject_id, term, severity, status, onset_date,
				 reporter, notes_redacted, last_event_id, last_occurred_at, last_offset,
				 version, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7::date,$8,$9,$10,$11,$12,1,now())
			ON CONFLICT (aggregate_id) DO UPDATE SET
				trial_id = EXCLUDED.trial_id,
				subject_id = EXCLUDED.subject_id,
				term = EXCLUDED.term,
				severity = EXCLUDED.severity,
				status = EXCLUDED.status,
				onset_date = EXCLUDED.onset_date,
				reporter = EXCLUDED.reporter,
				notes_redacted = EXCLUDED.notes_redacted,
				last_event_id = EXCLUDED.last_event_id,
				last_occurred_at = EXCLUDED.last_occurred_at,
				last_offset = EXCLUDED.last_offset,
				version = %s.version + 1,
				updated_at = now()
			WHERE EXCLUDED.last_offset > %s.last_offset`, tbl, tbl, tbl),
			r.AggregateID, r.TrialID, r.SubjectID, r.Term, r.Severity, r.Status,
			r.OnsetDate, r.Reporter, event.RedactText(r.Notes), r.EventID,
			r.OccurredAt, it.Offset)
		if err != nil {
			return fmt.Errorf("project reported %s: %w", it.EventID, err)
		}
		return nil

	case it.SeverityChanged != nil:
		sc := *it.SeverityChanged
		tag, err := tx.Exec(ctx, fmt.Sprintf(`
			UPDATE %s
			   SET severity = $2,
			       last_event_id = $3,
			       last_occurred_at = $4,
			       last_offset = $5,
			       version = version + 1,
			       updated_at = now()
			 WHERE aggregate_id = $1 AND last_offset < $5`, tbl),
			sc.AggregateID, sc.NewSeverity, sc.EventID, sc.OccurredAt, it.Offset)
		if err != nil {
			return fmt.Errorf("project severity change %s: %w", it.EventID, err)
		}
		if tag.RowsAffected() > 0 {
			return nil
		}
		trialID, subjectID := event.ParseAggregateID(sc.AggregateID)
		if trialID == "" {
			trialID = "unknown"
		}
		if subjectID == "" {
			subjectID = "unknown"
		}
		_, err = tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(aggregate_id, trial_id, subject_id, term, severity, status, onset_date,
				 reporter, notes_redacted, last_event_id, last_occurred_at, last_offset,
				 version, updated_at)
			VALUES ($1,$2,$3,'unknown',$4,'open',CURRENT_DATE,'unknown','',$5,$6,$7,1,now())
			ON CONFLICT (aggregate_id) DO UPDATE SET
				severity = EXCLUDED.severity,
				last_event_id = EXCLUDED.last_event_id,
				last_occurred_at = EXCLUDED.last_occurred_at,
				last_offset = EXCLUDED.last_offset,
				version = %s.version + 1,
				updated_at = now()
			WHERE EXCLUDED.last_offset > %s.last_offset`, tbl, tbl, tbl),
			sc.AggregateID, trialID, subjectID, sc.NewSeverity, sc.EventID,
			sc.OccurredAt, it.Offset)
		if err != nil {
			return fmt.Errorf("project severity change placeholder %s: %w", it.EventID, err)
		}
		return nil

	default:
		return fmt.Errorf("apply %s: item has no payload", it.EventID)
	}
}

// ResetProjection drops and recreates the inactive read-model schema.
func (s *Store) ResetProjection(ctx context.Context, schema string) error {
	if err := validateSchema(schema); err != nil {
		return err
	}
	ident := pgx.Identifier{schema}.Sanitize()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `DROP SCHEMA IF EXISTS `+ident+` CASCADE`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE SCHEMA `+ident); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, readModelDDL(schema)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// SwapProjection atomically points readers at target if the rebuild has applied
// at least the live projector's offset. It returns the previously active schema.
func (s *Store) SwapProjection(ctx context.Context, target string, appliedOffset int64) (string, error) {
	if err := validateSchema(target); err != nil {
		return "", err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, projectionLockKey); err != nil {
		return "", err
	}
	var active string
	var liveOffset int64
	if err := tx.QueryRow(ctx,
		`SELECT active_schema, last_offset FROM projection_state WHERE id = 1 FOR UPDATE`).
		Scan(&active, &liveOffset); err != nil {
		return "", err
	}
	if target == active {
		return active, tx.Commit(ctx)
	}
	if liveOffset > appliedOffset {
		return active, ErrNotCaughtUp
	}
	if _, err := tx.Exec(ctx,
		`UPDATE projection_state SET active_schema = $1, updated_at = now() WHERE id = 1`, target); err != nil {
		return active, err
	}
	return active, tx.Commit(ctx)
}
