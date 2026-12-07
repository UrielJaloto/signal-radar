package web

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"html/template"
	"net/http"
	"net/netip"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

const (
	sessionCookieName = "radar_session"
	loginPath         = "/auth/login"
	requestIDHeader   = "X-Request-ID"
)

//go:embed templates static
var embedded embed.FS

var errMissingSession = errors.New("missing session cookie")

type SessionAuthenticator interface {
	AuthenticateSession(ctx context.Context, value string) (authentication.SessionPrincipal, error)
}

type WatchReader interface {
	FindWatch(ctx context.Context, requester actor.Actor, watchID string) (catalog.WatchOutput, error)
	ListWatches(ctx context.Context, requester actor.Actor, input catalog.PageInput) (catalog.WatchPage, error)
}

type SignalReader interface {
	Search(ctx context.Context, requester actor.Actor, input insight.SearchInput) (insight.SearchPage, error)
	ReadTrend(ctx context.Context, requester actor.Actor, input insight.TrendInput) ([]insight.PointOutput, error)
}

type RuleReader interface {
	ListRules(ctx context.Context, requester actor.Actor, input rulebook.PageInput) (rulebook.RulePage, error)
}

type KeyLister interface {
	ListKeys(ctx context.Context, requester actor.Actor, input access.PageInput) (access.KeyPage, error)
}

type MemberLister interface {
	ListMembers(ctx context.Context, requester actor.Actor, input membership.PageInput) (membership.MemberPage, error)
}

type TargetLister interface {
	ListTargets(ctx context.Context, requester actor.Actor, filter discovery.TargetFilter) ([]target.Target, error)
}

type IDGenerator interface {
	GenerateID() string
}

type PageDependencies struct {
	Sessions SessionAuthenticator
	Watches  WatchReader
	Signals  SignalReader
	Rules    RuleReader
	Keys     KeyLister
	Members  MemberLister
	Targets  TargetLister
	IDs      IDGenerator
	Assets   *StaticFiles
}

type Pages struct {
	dependencies PageDependencies
	templates    map[string]*template.Template
	serveMux          *http.ServeMux
}

type pageRoute struct {
	pattern  string
	template string
	title    string
	load     func(request *http.Request, requester actor.Actor) (any, error)
}

type pageView struct {
	Title     string
	CSRFToken string
	Email     string
	Role      string
	Data      any
}

func NewPages(dependencies PageDependencies) *Pages {
	pages := &Pages{dependencies: dependencies, templates: map[string]*template.Template{}, serveMux: http.NewServeMux()}
	functions := template.FuncMap{"asset": dependencies.Assets.ResolvePath}
	for _, route := range pages.listRoutes() {
		pages.templates[route.template] = template.Must(template.New(route.template).Funcs(functions).ParseFS(embedded, "templates/layout.html", "templates/"+route.template))
		pages.serveMux.Handle(route.pattern, pages.serveRoute(route))
	}
	return pages
}

func (p *Pages) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	p.serveMux.ServeHTTP(writer, request)
}

func (p *Pages) listRoutes() []pageRoute {
	return []pageRoute{
		{pattern: "GET /{$}", template: "feed.html", title: "Feed", load: p.loadFeed},
		{pattern: "GET /watches", template: "watches.html", title: "Watches", load: p.loadWatches},
		{pattern: "GET /watches/{id}", template: "watch.html", title: "Watch", load: p.loadWatch},
		{pattern: "GET /search", template: "search.html", title: "Search", load: p.loadSearch},
		{pattern: "GET /alerts", template: "alerts.html", title: "Alerts", load: p.loadAlerts},
		{pattern: "GET /settings", template: "settings.html", title: "Settings", load: p.loadSettings},
		{pattern: "GET /targets", template: "targets.html", title: "Targets", load: p.loadTargets},
	}
}

func (p *Pages) serveRoute(route pageRoute) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		session, err := p.authenticate(request)
		if err != nil {
			rejectSession(writer, request, err)
			return
		}
		requester, err := buildActor(session.Principal, resolveRequestID(request, p.dependencies.IDs), readClientAddress(request))
		if err != nil {
			writeFailure(writer, err)
			return
		}
		data, err := route.load(request, requester)
		if err != nil {
			writeFailure(writer, err)
			return
		}
		view := pageView{Title: route.title, CSRFToken: session.CSRFToken, Email: session.Principal.Email, Role: session.Principal.Role, Data: data}
		p.render(writer, route.template, view)
	})
}

func (p *Pages) authenticate(request *http.Request) (authentication.SessionPrincipal, error) {
	cookie, err := request.Cookie(sessionCookieName)
	if err != nil || cookie.Value == "" {
		return authentication.SessionPrincipal{}, errMissingSession
	}
	return p.dependencies.Sessions.AuthenticateSession(request.Context(), cookie.Value)
}

func resolveRequestID(request *http.Request, ids IDGenerator) string {
	if requestID := request.Header.Get(requestIDHeader); requestID != "" {
		return requestID
	}
	return ids.GenerateID()
}

func buildActor(principal authentication.Principal, requestID string, address netip.Addr) (actor.Actor, error) {
	if principal.APIKeyID != "" {
		return actor.NewKeyActor(actor.KeyInput{
			TenantID: principal.TenantID, APIKeyID: principal.APIKeyID, RequestID: requestID, Scopes: principal.Scopes, ClientAddress: address,
		})
	}
	return actor.NewUserActor(actor.UserInput{
		TenantID: principal.TenantID, UserID: principal.UserID, Email: principal.Email, Role: principal.Role,
		RequestID: requestID, ClientAddress: address,
	})
}

func (p *Pages) render(writer http.ResponseWriter, name string, view pageView) {
	var buffer bytes.Buffer
	if err := p.templates[name].ExecuteTemplate(&buffer, "layout", view); err != nil {
		http.Error(writer, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "text/html; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-store")
	_, _ = buffer.WriteTo(writer)
}

func rejectSession(writer http.ResponseWriter, request *http.Request, err error) {
	if isUnavailable(err) {
		writeFailure(writer, err)
		return
	}
	http.Redirect(writer, request, loginPath, http.StatusSeeOther)
}

func readClientAddress(request *http.Request) netip.Addr {
	peer, err := netip.ParseAddrPort(request.RemoteAddr)
	if err != nil {
		return netip.Addr{}
	}
	return peer.Addr().Unmap()
}
