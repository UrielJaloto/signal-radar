package rest

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

const (
	exportFormatJSONLines = "jsonl"
	exportFormatCSV       = "csv"
	nextCursorHeader      = "Radar-Next-Cursor"
	formulaPrefixes       = "=+-@\t\r"
)

var exportColumns = []string{"id", "published_at", "source", "url", "organization", "title", "location", "sentiment", "topics", "text"}

type SignalExporter interface {
	Export(ctx context.Context, requester actor.Actor, input insight.ExportInput) (insight.ExportResult, error)
}

type ExportHandler struct {
	exporter SignalExporter
}

func NewExportHandler(exporter SignalExporter) *ExportHandler {
	return &ExportHandler{exporter: exporter}
}

func (h *ExportHandler) ExportSignals(writer http.ResponseWriter, request *http.Request) {
	format := request.URL.Query().Get("format")
	if format == "" {
		format = exportFormatJSONLines
	}
	if format != exportFormatJSONLines && format != exportFormatCSV {
		writeError(writer, request, fmt.Errorf("%w: format must be jsonl or csv", errInvalidParameter))
		return
	}
	input := insight.ExportInput{WatchID: request.PathValue("id"), Since: request.URL.Query().Get("since")}
	result, err := h.exporter.Export(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writer.Header().Set(nextCursorHeader, result.NextCursor)
	if format == exportFormatCSV {
		writeCSVExport(writer, result.Signals)
		return
	}
	writeJSONLinesExport(writer, result.Signals)
}

func writeJSONLinesExport(writer http.ResponseWriter, signals []insight.SignalView) {
	writer.Header().Set("Content-Type", "application/x-ndjson")
	writer.WriteHeader(http.StatusOK)
	encoder := json.NewEncoder(writer)
	for _, view := range signals {
		if encoder.Encode(toSignalResponse(view)) != nil {
			return
		}
	}
}

func writeCSVExport(writer http.ResponseWriter, signals []insight.SignalView) {
	writer.Header().Set("Content-Type", "text/csv; charset=utf-8")
	writer.WriteHeader(http.StatusOK)
	table := csv.NewWriter(writer)
	_ = table.Write(exportColumns)
	for _, view := range signals {
		_ = table.Write(buildExportRow(view))
	}
	table.Flush()
}

func buildExportRow(view insight.SignalView) []string {
	row := []string{
		view.ID, view.PublishedAt.UTC().Format(time.RFC3339), view.Source, view.URL,
		view.Attributes[signal.AttributeOrganization], view.Attributes[signal.AttributeTitle], view.Attributes[signal.AttributeLocation],
		view.Sentiment, strings.Join(view.Topics, " "), view.Text,
	}
	for index, cell := range row {
		row[index] = escapeFormula(cell)
	}
	return row
}

func escapeFormula(cell string) string {
	if cell != "" && strings.ContainsRune(formulaPrefixes, rune(cell[0])) {
		return "'" + cell
	}
	return cell
}
