package signal

import (
	"errors"
	"slices"
	"strings"
)

const (
	StatusNew       = "new"
	StatusDone      = "done"
	StatusDismissed = "dismissed"
	StatusWithdrawn = "withdrawn"
)

var ErrInvalidStatus = errors.New("invalid signal status")

var triageStatuses = []string{StatusNew, StatusDone, StatusDismissed}

func Statuses() []string {
	return []string{StatusNew, StatusDone, StatusDismissed, StatusWithdrawn}
}

func ValidateTriageStatus(status string) error {
	if !slices.Contains(triageStatuses, status) {
		return ErrInvalidStatus
	}
	return nil
}

func IdentifySource(source, externalID string) string {
	if source != SourceDocument {
		return source
	}
	format, _, isPrefixed := strings.Cut(externalID, ":")
	if !isPrefixed || format == "" {
		return source
	}
	return format
}
