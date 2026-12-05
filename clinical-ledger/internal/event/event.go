// Package event holds the clinical-ledger domain types, validation rules,
// upcasters and redaction policy.
package event

import "time"

const (
	TypeReported        = "AdverseEventReported"
	TypeSeverityChanged = "AdverseEventSeverityChanged"
)

// Envelope is the audit metadata carried by every event.
type Envelope struct {
	EventID       string    `json:"eventId"`
	EventType     string    `json:"eventType"`
	SchemaVersion int       `json:"schemaVersion"`
	AggregateID   string    `json:"aggregateId"`
	OccurredAt    time.Time `json:"occurredAt"`
	CorrelationID string    `json:"correlationId"`
	CausationID   string    `json:"causationId"`
	Actor         string    `json:"actor"`
}

// Reported is the current in-memory shape of an adverse event report.
type Reported struct {
	Envelope
	TrialID   string `json:"trialId"`
	SubjectID string `json:"subjectId"`
	Term      string `json:"term"`
	Severity  string `json:"severity"`
	Status    string `json:"status"`
	OnsetDate string `json:"onsetDate"`
	Reporter  string `json:"reporter"`
	Notes     string `json:"notes"`
}

// SeverityChanged is the current in-memory shape of a severity change.
type SeverityChanged struct {
	Envelope
	PreviousSeverity string `json:"previousSeverity"`
	NewSeverity      string `json:"newSeverity"`
	Reason           string `json:"reason"`
}

// ReportedWireV1 is the Avro v1 writer shape (no status field).
type ReportedWireV1 struct {
	EventID       string    `avro:"eventId"`
	EventType     string    `avro:"eventType"`
	SchemaVersion int       `avro:"schemaVersion"`
	AggregateID   string    `avro:"aggregateId"`
	OccurredAt    time.Time `avro:"occurredAt"`
	CorrelationID string    `avro:"correlationId"`
	CausationID   string    `avro:"causationId"`
	Actor         string    `avro:"actor"`
	TrialID       string    `avro:"trialId"`
	SubjectID     string    `avro:"subjectId"`
	Term          string    `avro:"term"`
	Severity      string    `avro:"severity"`
	OnsetDate     string    `avro:"onsetDate"`
	Reporter      string    `avro:"reporter"`
	Notes         string    `avro:"notes"`
}

// ReportedWireV2 is the Avro v2 writer shape (adds status).
type ReportedWireV2 struct {
	EventID       string    `avro:"eventId"`
	EventType     string    `avro:"eventType"`
	SchemaVersion int       `avro:"schemaVersion"`
	AggregateID   string    `avro:"aggregateId"`
	OccurredAt    time.Time `avro:"occurredAt"`
	CorrelationID string    `avro:"correlationId"`
	CausationID   string    `avro:"causationId"`
	Actor         string    `avro:"actor"`
	TrialID       string    `avro:"trialId"`
	SubjectID     string    `avro:"subjectId"`
	Term          string    `avro:"term"`
	Severity      string    `avro:"severity"`
	OnsetDate     string    `avro:"onsetDate"`
	Reporter      string    `avro:"reporter"`
	Notes         string    `avro:"notes"`
	Status        string    `avro:"status"`
}

// SeverityChangedWireV1 is the Avro v1 writer shape for severity changes.
type SeverityChangedWireV1 struct {
	EventID          string    `avro:"eventId"`
	EventType        string    `avro:"eventType"`
	SchemaVersion    int       `avro:"schemaVersion"`
	AggregateID      string    `avro:"aggregateId"`
	OccurredAt       time.Time `avro:"occurredAt"`
	CorrelationID    string    `avro:"correlationId"`
	CausationID      string    `avro:"causationId"`
	Actor            string    `avro:"actor"`
	PreviousSeverity string    `avro:"previousSeverity"`
	NewSeverity      string    `avro:"newSeverity"`
	Reason           string    `avro:"reason"`
}

// WireV1 converts a report to the v1 writer shape.
func (r Reported) WireV1() ReportedWireV1 {
	return ReportedWireV1{
		EventID: r.EventID, EventType: r.EventType, SchemaVersion: 1,
		AggregateID: r.AggregateID, OccurredAt: r.OccurredAt,
		CorrelationID: r.CorrelationID, CausationID: r.CausationID, Actor: r.Actor,
		TrialID: r.TrialID, SubjectID: r.SubjectID, Term: r.Term, Severity: r.Severity,
		OnsetDate: r.OnsetDate, Reporter: r.Reporter, Notes: r.Notes,
	}
}

// WireV2 converts a report to the v2 writer shape.
func (r Reported) WireV2() ReportedWireV2 {
	return ReportedWireV2{
		EventID: r.EventID, EventType: r.EventType, SchemaVersion: 2,
		AggregateID: r.AggregateID, OccurredAt: r.OccurredAt,
		CorrelationID: r.CorrelationID, CausationID: r.CausationID, Actor: r.Actor,
		TrialID: r.TrialID, SubjectID: r.SubjectID, Term: r.Term, Severity: r.Severity,
		OnsetDate: r.OnsetDate, Reporter: r.Reporter, Notes: r.Notes, Status: r.Status,
	}
}

// WireV1 converts a severity change to its writer shape.
func (s SeverityChanged) WireV1() SeverityChangedWireV1 {
	return SeverityChangedWireV1{
		EventID: s.EventID, EventType: s.EventType, SchemaVersion: 1,
		AggregateID: s.AggregateID, OccurredAt: s.OccurredAt,
		CorrelationID: s.CorrelationID, CausationID: s.CausationID, Actor: s.Actor,
		PreviousSeverity: s.PreviousSeverity, NewSeverity: s.NewSeverity, Reason: s.Reason,
	}
}
