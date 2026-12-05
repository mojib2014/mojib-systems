// Package schemas embeds the Avro contracts shipped with the ledger.
package schemas

import _ "embed"

const (
	SubjectReported       = "clinical.AdverseEventReported-value"
	SubjectSeverityChange = "clinical.AdverseEventSeverityChanged-value"
)

//go:embed adverse_event_reported.v1.avsc
var ReportedV1 string

//go:embed adverse_event_reported.v2.avsc
var ReportedV2 string

//go:embed adverse_event_severity_changed.v1.avsc
var SeverityChangedV1 string
