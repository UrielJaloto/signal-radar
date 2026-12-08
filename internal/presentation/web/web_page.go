package web

import (
	"errors"
	"html/template"
	"net/http"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

const (
	pageSize    = 20
	chartWidth  = 640
	chartHeight = 200
)

var failureRules = []struct {
	status    int
	sentinels []error
}{
	{status: http.StatusBadRequest, sentinels: []error{page.ErrInvalidLimit, page.ErrInvalidCursor, trend.ErrInvalidWindow, insight.ErrInvalidPeriod, live.ErrTooManyWatches, insight.ErrInvalidStatus}},
	{status: http.StatusForbidden, sentinels: []error{catalog.ErrForbidden, insight.ErrForbidden, rulebook.ErrForbidden, access.ErrForbidden, membership.ErrForbidden, live.ErrForbidden, discovery.ErrForbidden}},
	{status: http.StatusNotFound, sentinels: []error{catalog.ErrWatchNotFound, insight.ErrWatchNotFound, live.ErrWatchNotFound}},
	{status: http.StatusServiceUnavailable, sentinels: []error{signin.ErrProviderUnavailable}},
}

type feedData struct {
	Watches []catalog.WatchOutput
	WatchID string
	Signals []insight.SignalView
}

type watchData struct {
	Watch    catalog.WatchOutput
	Window   string
	Chart    template.HTML
	Status   string
	Statuses []string
	Signals  []insight.SignalView
}

type targetsData struct {
	Counts  []stateCount
	Targets []target.Target
}

type stateCount struct {
	State string
	Count int
}

type searchData struct {
	Query      string
	Signals    []insight.SignalView
	NextCursor string
}

type settingsData struct {
	Keys    []access.KeyOutput
	Members []membership.MemberOutput
}

func (p *Pages) loadFeed(request *http.Request, requester actor.Actor) (any, error) {
	watches, err := p.dependencies.Watches.ListWatches(request.Context(), requester, catalog.PageInput{Limit: pageSize})
	if err != nil {
		return nil, err
	}
	watchID := request.URL.Query().Get("watch_id")
	if watchID == "" && len(watches.Watches) > 0 {
		watchID = watches.Watches[0].ID
	}
	input := insight.SearchInput{Filters: insight.SignalFilters{WatchID: watchID}, Limit: pageSize}
	signals, err := p.dependencies.Signals.Search(request.Context(), requester, input)
	if err != nil {
		return nil, err
	}
	return feedData{Watches: watches.Watches, WatchID: watchID, Signals: signals.Signals}, nil
}

func (p *Pages) loadWatches(request *http.Request, requester actor.Actor) (any, error) {
	input := catalog.PageInput{Cursor: request.URL.Query().Get("cursor"), Limit: pageSize}
	return p.dependencies.Watches.ListWatches(request.Context(), requester, input)
}

func (p *Pages) loadWatch(request *http.Request, requester actor.Actor) (any, error) {
	watch, err := p.dependencies.Watches.FindWatch(request.Context(), requester, request.PathValue("id"))
	if err != nil {
		return nil, err
	}
	window := request.URL.Query().Get("window")
	if window == "" {
		window = trend.WindowDay
	}
	points, err := p.dependencies.Signals.ReadTrend(request.Context(), requester, insight.TrendInput{WatchID: watch.ID, Window: window})
	if err != nil {
		return nil, err
	}
	status := request.URL.Query().Get("status")
	if status == "" {
		status = signal.StatusNew
	}
	signals, err := p.dependencies.Signals.Search(request.Context(), requester, insight.SearchInput{Filters: insight.SignalFilters{WatchID: watch.ID, Status: status}, Limit: pageSize})
	if err != nil {
		return nil, err
	}
	return watchData{
		Watch: watch, Window: window, Chart: BuildTrendChart(points, chartWidth, chartHeight),
		Status: status, Statuses: signal.Statuses(), Signals: signals.Signals,
	}, nil
}

func (p *Pages) loadTargets(request *http.Request, requester actor.Actor) (any, error) {
	listed, err := p.dependencies.Targets.ListTargets(request.Context(), requester, discovery.TargetFilter{})
	if err != nil {
		return nil, err
	}
	return targetsData{Counts: countStates(listed), Targets: listed}, nil
}

func countStates(listed []target.Target) []stateCount {
	perState := map[string]int{}
	for _, known := range listed {
		perState[known.State()]++
	}
	counts := make([]stateCount, 0, len(target.States()))
	for _, state := range target.States() {
		counts = append(counts, stateCount{State: state, Count: perState[state]})
	}
	return counts
}

func (p *Pages) loadSearch(request *http.Request, requester actor.Actor) (any, error) {
	query := request.URL.Query()
	input := insight.SearchInput{Query: query.Get("q"), Cursor: query.Get("cursor"), Limit: pageSize}
	result, err := p.dependencies.Signals.Search(request.Context(), requester, input)
	if err != nil {
		return nil, err
	}
	return searchData{Query: input.Query, Signals: result.Signals, NextCursor: result.NextCursor}, nil
}

func (p *Pages) loadAlerts(request *http.Request, requester actor.Actor) (any, error) {
	input := rulebook.PageInput{Cursor: request.URL.Query().Get("cursor"), Limit: pageSize}
	return p.dependencies.Rules.ListRules(request.Context(), requester, input)
}

func (p *Pages) loadSettings(request *http.Request, requester actor.Actor) (any, error) {
	keys, err := p.dependencies.Keys.ListKeys(request.Context(), requester, access.PageInput{Limit: pageSize})
	if err != nil {
		return nil, err
	}
	members, err := p.dependencies.Members.ListMembers(request.Context(), requester, membership.PageInput{Limit: pageSize})
	if err != nil {
		return nil, err
	}
	return settingsData{Keys: keys.Keys, Members: members.Members}, nil
}

func writeFailure(writer http.ResponseWriter, err error) {
	status := resolveStatus(err)
	http.Error(writer, http.StatusText(status), status)
}

func resolveStatus(err error) int {
	if isUnavailable(err) {
		return http.StatusServiceUnavailable
	}
	for _, rule := range failureRules {
		if slices.ContainsFunc(rule.sentinels, func(sentinel error) bool { return errors.Is(err, sentinel) }) {
			return rule.status
		}
	}
	return http.StatusInternalServerError
}

func isUnavailable(err error) bool {
	var outage interface{ Unavailable() bool }
	return errors.As(err, &outage) && outage.Unavailable()
}
