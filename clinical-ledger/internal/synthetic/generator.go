// Package synthetic generates deterministic, clearly-synthetic clinical events.
package synthetic

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/google/uuid"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
)

var (
	terms = []string{
		"Headache", "Nausea", "Rash", "Elevated ALT", "Dizziness",
		"Fatigue", "Injection site reaction", "Pyrexia", "Vomiting", "Insomnia",
	}
	severities = []string{"mild", "moderate", "severe", "life-threatening"}
	reasons    = []string{
		"clinician reassessment", "new lab result", "subject reported worsening",
		"dose adjustment", "follow-up visit",
	}
)

// Generator produces reproducible synthetic events.
type Generator struct {
	rng *rand.Rand
}

// New returns a generator with the given seed.
func New(seed int64) *Generator {
	return &Generator{rng: rand.New(rand.NewSource(seed))}
}

// Reported builds one synthetic adverse-event report.
func (g *Generator) Reported(now time.Time) event.Reported {
	trial := fmt.Sprintf("TRIAL-%03d", g.rng.Intn(10)+1)
	subject := fmt.Sprintf("SUBJ-%04d", g.rng.Intn(1000)+1)
	term := terms[g.rng.Intn(len(terms))]
	status := "open"
	if g.rng.Intn(10) == 0 {
		status = "closed"
	}
	return event.Reported{
		Envelope: event.Envelope{
			EventID:       g.id(),
			EventType:     event.TypeReported,
			SchemaVersion: 2,
			AggregateID:   fmt.Sprintf("trial/%s/subject/%s", trial, subject),
			OccurredAt:    now.UTC(),
			CorrelationID: g.id(),
			Actor:         "system:synthetic-generator",
		},
		TrialID:   trial,
		SubjectID: subject,
		Term:      term,
		Severity:  g.severity(),
		Status:    status,
		OnsetDate: now.AddDate(0, 0, -g.rng.Intn(30)).Format("2006-01-02"),
		Reporter:  fmt.Sprintf("site-%02d", g.rng.Intn(20)+1),
		Notes:     g.notes(term),
	}
}

// SeverityChanged builds a synthetic severity change for an existing report.
func (g *Generator) SeverityChanged(r event.Reported, now time.Time) event.SeverityChanged {
	next := g.severity()
	for next == r.Severity {
		next = g.severity()
	}
	return event.SeverityChanged{
		Envelope: event.Envelope{
			EventID:       g.id(),
			EventType:     event.TypeSeverityChanged,
			SchemaVersion: 1,
			AggregateID:   r.AggregateID,
			OccurredAt:    now.UTC(),
			CorrelationID: r.CorrelationID,
			CausationID:   r.EventID,
			Actor:         "system:synthetic-generator",
		},
		PreviousSeverity: r.Severity,
		NewSeverity:      next,
		Reason:           reasons[g.rng.Intn(len(reasons))],
	}
}

func (g *Generator) id() string {
	var b [16]byte
	_, _ = g.rng.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return uuid.Must(uuid.FromBytes(b[:])).String()
}

func (g *Generator) severity() string {
	n := g.rng.Intn(100)
	switch {
	case n < 50:
		return severities[0]
	case n < 80:
		return severities[1]
	case n < 95:
		return severities[2]
	default:
		return severities[3]
	}
}

func (g *Generator) notes(term string) string {
	switch g.rng.Intn(3) {
	case 0:
		return fmt.Sprintf("Synthetic note for %s. Contact synth-%d@example.test or 555-555-01%02d. MRN: SYNTH-%06d.",
			term, g.rng.Intn(1000), g.rng.Intn(100), g.rng.Intn(1000000))
	case 1:
		return fmt.Sprintf("Follow-up call regarding %s. Subject phone 555-555-01%02d; no email on file.",
			term, g.rng.Intn(100))
	default:
		return fmt.Sprintf("Synthetic chart note for %s. SSN 000-00-%04d (test data only).",
			term, g.rng.Intn(10000))
	}
}
