package event

import "regexp"

var (
	reEmail = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	rePhone = regexp.MustCompile(`\b(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}\b`)
	reMRN   = regexp.MustCompile(`(?i)\bMRN[:\s#]*[A-Z0-9\-]+\b`)
	reSSN   = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
)

// RedactText removes direct identifiers from free text before it is indexed,
// logged or exposed through the read API.
func RedactText(s string) string {
	s = reEmail.ReplaceAllString(s, "[redacted-email]")
	s = rePhone.ReplaceAllString(s, "[redacted-phone]")
	s = reMRN.ReplaceAllString(s, "[redacted-mrn]")
	s = reSSN.ReplaceAllString(s, "[redacted-ssn]")
	return s
}

// RedactReported returns a copy with notes redacted.
func RedactReported(r Reported) Reported {
	r.Notes = RedactText(r.Notes)
	return r
}

// LogSafe returns structured-log fields that never include free-text notes.
func (r Reported) LogSafe() []any {
	return []any{
		"event_id", r.EventID,
		"aggregate_id", r.AggregateID,
		"event_type", r.EventType,
		"severity", r.Severity,
		"status", r.Status,
	}
}
