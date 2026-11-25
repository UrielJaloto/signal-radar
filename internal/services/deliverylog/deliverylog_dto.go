package deliverylog

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

type ListInput struct {
	TenantID string
	RuleID   string
	Cursor   string
	Limit    int
}

type DeliveryQuery struct {
	TenantID string
	RuleID   string
	Cursor   page.Cursor
	Limit    page.Limit
}

type DeliveryView struct {
	ID            string
	Status        string
	Attempts      int
	LastError     string
	CreatedAt     time.Time
	LastAttemptAt time.Time
	NextAttemptAt time.Time
}

type DeliveryPage struct {
	Deliveries []DeliveryView
	NextCursor string
}
