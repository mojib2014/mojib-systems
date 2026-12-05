package event

import (
	"fmt"
	"strconv"
	"time"
)

// UpcastReported turns any supported writer schema (v1 or v2) into the current
// domain shape. v1 has no status, so the v2 default "open" is applied here.
func UpcastReported(m map[string]any) (Reported, error) {
	env, err := upcastEnvelope(m)
	if err != nil {
		return Reported{}, err
	}
	r := Reported{
		Envelope:  env,
		TrialID:   getString(m, "trialId"),
		SubjectID: getString(m, "subjectId"),
		Term:      getString(m, "term"),
		Severity:  getString(m, "severity"),
		Status:    getStringDefault(m, "status", "open"),
		OnsetDate: getString(m, "onsetDate"),
		Reporter:  getString(m, "reporter"),
		Notes:     getString(m, "notes"),
	}
	return r, nil
}

// UpcastSeverityChanged turns the v1 severity-change payload into the domain shape.
func UpcastSeverityChanged(m map[string]any) (SeverityChanged, error) {
	env, err := upcastEnvelope(m)
	if err != nil {
		return SeverityChanged{}, err
	}
	return SeverityChanged{
		Envelope:         env,
		PreviousSeverity: getString(m, "previousSeverity"),
		NewSeverity:      getString(m, "newSeverity"),
		Reason:           getString(m, "reason"),
	}, nil
}

func upcastEnvelope(m map[string]any) (Envelope, error) {
	occurredAt, err := getTime(m, "occurredAt")
	if err != nil {
		return Envelope{}, err
	}
	version, err := getInt(m, "schemaVersion")
	if err != nil {
		return Envelope{}, err
	}
	env := Envelope{
		EventID:       getString(m, "eventId"),
		EventType:     getString(m, "eventType"),
		SchemaVersion: version,
		AggregateID:   getString(m, "aggregateId"),
		OccurredAt:    occurredAt,
		CorrelationID: getString(m, "correlationId"),
		CausationID:   getString(m, "causationId"),
		Actor:         getString(m, "actor"),
	}
	if env.EventID == "" {
		return Envelope{}, fmt.Errorf("upcast: missing eventId")
	}
	if env.EventType == "" {
		return Envelope{}, fmt.Errorf("upcast: missing eventType")
	}
	return env, nil
}

func getString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func getStringDefault(m map[string]any, key, def string) string {
	if s := getString(m, key); s != "" {
		return s
	}
	return def
}

func getInt(m map[string]any, key string) (int, error) {
	v, ok := m[key]
	if !ok || v == nil {
		return 0, fmt.Errorf("upcast: missing %s", key)
	}
	switch n := v.(type) {
	case int:
		return n, nil
	case int32:
		return int(n), nil
	case int64:
		return int(n), nil
	case float64:
		return int(n), nil
	case string:
		i, err := strconv.Atoi(n)
		if err != nil {
			return 0, fmt.Errorf("upcast: %s is not an int: %w", key, err)
		}
		return i, nil
	default:
		return 0, fmt.Errorf("upcast: %s has unsupported type %T", key, v)
	}
}

func getTime(m map[string]any, key string) (time.Time, error) {
	v, ok := m[key]
	if !ok || v == nil {
		return time.Time{}, fmt.Errorf("upcast: missing %s", key)
	}
	switch t := v.(type) {
	case time.Time:
		return t.UTC(), nil
	case int64:
		return time.UnixMilli(t).UTC(), nil
	case int32:
		return time.UnixMilli(int64(t)).UTC(), nil
	case float64:
		return time.UnixMilli(int64(t)).UTC(), nil
	case string:
		if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return parsed.UTC(), nil
		}
		ms, err := strconv.ParseInt(t, 10, 64)
		if err != nil {
			return time.Time{}, fmt.Errorf("upcast: %s is not a timestamp: %w", key, err)
		}
		return time.UnixMilli(ms).UTC(), nil
	default:
		return time.Time{}, fmt.Errorf("upcast: %s has unsupported type %T", key, v)
	}
}
