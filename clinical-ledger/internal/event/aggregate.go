package event

import "strings"

// ParseAggregateID extracts the trial and subject from the canonical
// trial/{trialId}/subject/{subjectId} aggregate id.
func ParseAggregateID(id string) (trialID, subjectID string) {
	parts := strings.Split(id, "/")
	for i := 0; i+1 < len(parts); i += 2 {
		switch parts[i] {
		case "trial":
			trialID = parts[i+1]
		case "subject":
			subjectID = parts[i+1]
		}
	}
	return trialID, subjectID
}
