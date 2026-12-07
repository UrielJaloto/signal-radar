package rest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

type SignalInsight interface {
	Search(ctx context.Context, requester actor.Actor, input insight.SearchInput) (insight.SearchPage, error)
	Summarize(ctx context.Context, requester actor.Actor, input insight.SummaryInput) (insight.SummaryResult, error)
	ReadTrend(ctx context.Context, requester actor.Actor, input insight.TrendInput) ([]insight.PointOutput, error)
	ListDeliveries(ctx context.Context, requester actor.Actor, input insight.DeliveryListInput) (insight.DeliveryListPage, error)
	ChangeStatus(ctx context.Context, requester actor.Actor, input insight.StatusInput) error
}

type changeStatusRequest struct {
	Status string `json:"status"`
}

type SignalHandler struct {
	insight SignalInsight
}

func NewSignalHandler(insight SignalInsight) *SignalHandler {
	return &SignalHandler{insight: insight}
}

func (h *SignalHandler) SearchSignals(writer http.ResponseWriter, request *http.Request) {
	input, err := parseSearchInput(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	searchPage, err := h.insight.Search(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[signalResponse]{Items: convertItems(searchPage.Signals, toSignalResponse), NextCursor: searchPage.NextCursor})
}

func parseSearchInput(request *http.Request) (insight.SearchInput, error) {
	query := request.URL.Query()
	from, to, err := parsePeriod(query)
	if err != nil {
		return insight.SearchInput{}, err
	}
	cursor, limit, err := parsePage(request)
	if err != nil {
		return insight.SearchInput{}, err
	}
	isJobPostingOnly, err := parseOptionalBool(query.Get("is_job_posting"))
	if err != nil {
		return insight.SearchInput{}, fmt.Errorf("%w: is_job_posting", errInvalidParameter)
	}
	filters := insight.SignalFilters{
		WatchID: query.Get("watch_id"), Source: query.Get("source"), Topic: query.Get("topic"), Sentiment: query.Get("sentiment"), IsJobPostingOnly: isJobPostingOnly,
	}
	return insight.SearchInput{Query: query.Get("q"), Filters: filters, From: from, To: to, Cursor: cursor, Limit: limit}, nil
}

func (h *SignalHandler) ChangeStatus(writer http.ResponseWriter, request *http.Request) {
	var body changeStatusRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	input := insight.StatusInput{Fingerprint: request.PathValue("fingerprint"), Status: body.Status}
	if err := h.insight.ChangeStatus(request.Context(), readActor(request.Context()), input); err != nil {
		writeError(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (h *SignalHandler) SummarizeSignals(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	from, to, err := parsePeriod(query)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	summary, err := h.insight.Summarize(request.Context(), readActor(request.Context()), insight.SummaryInput{WatchID: query.Get("watch_id"), From: from, To: to})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toSummaryResponse(summary))
}

func (h *SignalHandler) ReadTrend(writer http.ResponseWriter, request *http.Request) {
	input := insight.TrendInput{WatchID: request.PathValue("id"), Window: request.URL.Query().Get("window")}
	points, err := h.insight.ReadTrend(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, trendResponse{Window: input.Window, Points: convertItems(points, toPointResponse)})
}

func (h *SignalHandler) ListDeliveries(writer http.ResponseWriter, request *http.Request) {
	cursor, limit, err := parsePage(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	input := insight.DeliveryListInput{RuleID: request.PathValue("id"), Cursor: cursor, Limit: limit}
	deliveries, err := h.insight.ListDeliveries(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[deliveryResponse]{Items: convertItems(deliveries.Deliveries, toDeliveryResponse), NextCursor: deliveries.NextCursor})
}

func parsePeriod(query url.Values) (time.Time, time.Time, error) {
	from, fromError := parseOptionalTime(query.Get("from"))
	to, toError := parseOptionalTime(query.Get("to"))
	if fromError != nil || toError != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: from and to must be RFC 3339 times", errInvalidParameter)
	}
	return from, to, nil
}

func parseOptionalTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339, value)
}

func parseOptionalBool(value string) (bool, error) {
	if value == "" {
		return false, nil
	}
	return strconv.ParseBool(value)
}
