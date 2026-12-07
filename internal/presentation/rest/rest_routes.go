package rest

import (
	"net/http"
	"slices"
)

type HandlerSet struct {
	Watches *WatchHandler
	Signals *SignalHandler
	Rules   *RuleHandler
	Keys    *KeyHandler
	Members *MemberHandler
	Audit   *AuditHandler
	Exports *ExportHandler
	Targets *TargetHandler
}

type resourceRoute struct {
	pattern string
	handler http.HandlerFunc
}

func (r *router) registerResources() {
	handlers := r.dependencies.Handlers
	routes := slices.Concat(
		listWatchRoutes(handlers.Watches), listSignalRoutes(handlers.Signals), listExportRoutes(handlers.Exports), listRuleRoutes(handlers.Rules),
		listAccessRoutes(handlers.Keys, handlers.Audit), listMemberRoutes(handlers.Members), listTargetRoutes(handlers.Targets),
	)
	for _, route := range routes {
		r.handleResource(route.pattern, route.handler)
	}
}

func listWatchRoutes(watches *WatchHandler) []resourceRoute {
	return []resourceRoute{
		{"POST /v1/watches", watches.CreateWatch},
		{"GET /v1/watches", watches.ListWatches},
		{"GET /v1/watches/{id}", watches.FindWatch},
		{"PATCH /v1/watches/{id}", watches.UpdateWatch},
		{"DELETE /v1/watches/{id}", watches.DeleteWatch},
	}
}

func listSignalRoutes(signals *SignalHandler) []resourceRoute {
	return []resourceRoute{
		{"GET /v1/watches/{id}/trend", signals.ReadTrend},
		{"GET /v1/signals", signals.SearchSignals},
		{"GET /v1/signals/summary", signals.SummarizeSignals},
		{"PATCH /v1/signals/{fingerprint}", signals.ChangeStatus},
		{"GET /v1/alert-rules/{id}/deliveries", signals.ListDeliveries},
	}
}

func listExportRoutes(exports *ExportHandler) []resourceRoute {
	return []resourceRoute{{"GET /v1/watches/{id}/export", exports.ExportSignals}}
}

func listRuleRoutes(rules *RuleHandler) []resourceRoute {
	return []resourceRoute{
		{"POST /v1/alert-rules", rules.CreateRule},
		{"GET /v1/alert-rules", rules.ListRules},
		{"GET /v1/alert-rules/{id}", rules.FindRule},
		{"PATCH /v1/alert-rules/{id}", rules.UpdateRule},
		{"DELETE /v1/alert-rules/{id}", rules.DeleteRule},
	}
}

func listAccessRoutes(keys *KeyHandler, audit *AuditHandler) []resourceRoute {
	return []resourceRoute{
		{"POST /v1/api-keys", keys.IssueKey},
		{"GET /v1/api-keys", keys.ListKeys},
		{"DELETE /v1/api-keys/{id}", keys.RevokeKey},
		{"GET /v1/audit", audit.ListAudit},
	}
}

func listMemberRoutes(members *MemberHandler) []resourceRoute {
	return []resourceRoute{
		{"POST /v1/members", members.InviteMember},
		{"GET /v1/members", members.ListMembers},
		{"PATCH /v1/members/{email}", members.ChangeMemberRole},
		{"DELETE /v1/members/{email}", members.RemoveMember},
	}
}

func listTargetRoutes(targets *TargetHandler) []resourceRoute {
	return []resourceRoute{
		{"GET /v1/targets", targets.ListTargets},
		{"POST /v1/targets", targets.CreateTarget},
		{"PATCH /v1/targets/{format}/{reference}", targets.ChangeTargetState},
	}
}
