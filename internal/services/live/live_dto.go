package live

type SubscribeInput struct {
	WatchIDs []string
}

type SubscriptionRequest struct {
	TenantID         string
	WatchIDs         []string
	MaximumPerTenant int
}

type Event struct {
	TenantID string
	WatchIDs []string
	Payload  []byte
}
