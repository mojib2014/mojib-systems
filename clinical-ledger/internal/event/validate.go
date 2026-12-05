package event

import (
	"fmt"
	"time"
)

var validSeverities = map[string]bool{
	"mild": true, "moderate": true, "severe": true, "life-threatening": true,
}

var validStatuses = map[string]bool{"open": true, "closed": true}

// ValidateReported enforces the report invariants before the event can be projected.
func ValidateReported(r Reported) error {
	if err := validateEnvelope(r.Envelope, TypeReported); err != nil {
		return err
	}
	if r.TrialID == "" {
		return fmt.Errorf("report: trialId is required")
	}
	if r.SubjectID == "" {
		return fmt.Errorf("report: subjectId is required")
	}
	if r.Term == "" {
		return fmt.Errorf("report: term is required")
	}
	if !validSeverities[r.Severity] {
		return fmt.Errorf("report: invalid severity %q", r.Severity)
	}
	if !validStatuses[r.Status] {
		return fmt.Errorf("report: invalid status %q", r.Status)
	}
	if _, err := time.Parse("2006-01-02", r.OnsetDate); err != nil {
		return fmt.Errorf("report: invalid onsetDate %q: %w", r.OnsetDate, err)
	}
	if r.Reporter == "" {
		return fmt.Errorf("report: reporter is required")
	}
	return nil
}

// ValidateSeverityChanged enforces the severity-change invariants.
func ValidateSeverityChanged(s SeverityChanged) error {
	if err := validateEnvelope(s.Envelope, TypeSeverityChanged); err != nil {
		return err
	}
	if !validSeverities[s.PreviousSeverity] {
		return fmt.Errorf("severity change: invalid previousSeverity %q", s.PreviousSeverity)
	}
	if !validSeverities[s.NewSeverity] {
		return fmt.Errorf("severity change: invalid newSeverity %q", s.NewSeverity)
	}
	if s.NewSeverity == s.PreviousSeverity {
		return fmt.Errorf("severity change: newSeverity equals previousSeverity")
	}
	if s.Reason == "" {
		return fmt.Errorf("severity change: reason is required")
	}
	return nil
}

func validateEnvelope(e Envelope, wantType string) error {
	if e.EventID == "" {
		return fmt.Errorf("envelope: eventId is required")
	}
	if e.EventType != wantType {
		return fmt.Errorf("envelope: eventType %q, want %q", e.EventType, wantType)
	}
	if e.SchemaVersion < 1 {
		return fmt.Errorf("envelope: schemaVersion must be >= 1")
	}
	if e.AggregateID == "" {
		return fmt.Errorf("envelope: aggregateId is required")
	}
	if e.OccurredAt.IsZero() {
		return fmt.Errorf("envelope: occurredAt is required")
	}
	if e.Actor == "" {
		return fmt.Errorf("envelope: actor is required")
	}
	return nil
}
