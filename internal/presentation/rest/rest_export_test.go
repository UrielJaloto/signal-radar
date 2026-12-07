package rest

import (
	"bufio"
	"context"
	"encoding/csv"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

type fakeExporter struct {
	input   insight.ExportInput
	result  insight.ExportResult
	failure error
}

func (f *fakeExporter) Export(_ context.Context, _ actor.Actor, input insight.ExportInput) (insight.ExportResult, error) {
	f.input = input
	return f.result, f.failure
}

func (f *fakeInsight) Export(context.Context, actor.Actor, insight.ExportInput) (insight.ExportResult, error) {
	return insight.ExportResult{}, f.failure
}

func exportRequest(t *testing.T, target string) *http.Request {
	t.Helper()
	return withPathValue(resourceRequest(t, http.MethodGet, target, ""), "id", "w-1")
}

func TestExportController_Export_JSONLines(t *testing.T) {
	views := []insight.SignalView{{ID: "s-1", PublishedAt: testInstant}, {ID: "s-2", PublishedAt: testInstant}, {ID: "s-3", PublishedAt: testInstant}}
	exporter := &fakeExporter{result: insight.ExportResult{Signals: views, NextCursor: "next-3"}}
	response := serve(http.HandlerFunc(NewExportHandler(exporter).ExportSignals), exportRequest(t, "/v1/watches/w-1/export?since=c-0"))
	lines := 0
	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		lines++
	}
	if response.Code != http.StatusOK || lines != 3 || response.Header().Get("Radar-Next-Cursor") != "next-3" {
		t.Fatalf("code = %d, lines = %d, headers = %v", response.Code, lines, response.Header())
	}
	if exporter.input != (insight.ExportInput{WatchID: "w-1", Since: "c-0"}) || response.Header().Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("input = %+v", exporter.input)
	}
}

func TestExportController_Export_CSVEscapesFormulas(t *testing.T) {
	view := insight.SignalView{
		ID: "s-1", PublishedAt: testInstant, Text: "-1 day", Topics: []string{"go", "jobs"},
		Attributes: map[string]string{"organization": "@acme", "title": `=HYPERLINK("https://evil.example","x")`, "location": "Remote"},
	}
	exporter := &fakeExporter{result: insight.ExportResult{Signals: []insight.SignalView{view}, NextCursor: "n"}}
	response := serve(http.HandlerFunc(NewExportHandler(exporter).ExportSignals), exportRequest(t, "/v1/watches/w-1/export?format=csv"))
	rows, err := csv.NewReader(strings.NewReader(response.Body.String())).ReadAll()
	if err != nil || response.Code != http.StatusOK || len(rows) != 2 {
		t.Fatalf("code = %d, rows = %v, error = %v", response.Code, rows, err)
	}
	row := rows[1]
	if row[4] != "'@acme" || !strings.HasPrefix(row[5], "'=HYPERLINK") || row[6] != "Remote" || row[8] != "go jobs" || row[9] != "'-1 day" {
		t.Fatalf("row = %q", row)
	}
}

func TestExportController_Export_Errors(t *testing.T) {
	exporter := &fakeExporter{}
	handler := http.HandlerFunc(NewExportHandler(exporter).ExportSignals)
	if response := serve(handler, exportRequest(t, "/v1/watches/w-1/export?format=xml")); response.Code != http.StatusBadRequest {
		t.Fatalf("format = %d", response.Code)
	}
	exporter.failure = insight.ErrWatchNotFound
	if response := serve(handler, exportRequest(t, "/v1/watches/w-1/export")); response.Code != http.StatusNotFound {
		t.Fatalf("missing watch = %d", response.Code)
	}
}

type brokenWriter struct {
	header http.Header
	writes int
}

func (w *brokenWriter) Header() http.Header { return w.header }

func (w *brokenWriter) WriteHeader(int) {}

func (w *brokenWriter) Write([]byte) (int, error) {
	w.writes++
	return 0, errBrokenPipe
}

var errBrokenPipe = errors.New("broken pipe")

func TestExportController_Export_StopsOnBrokenConnection(t *testing.T) {
	views := []insight.SignalView{{ID: "s-1"}, {ID: "s-2"}}
	exporter := &fakeExporter{result: insight.ExportResult{Signals: views}}
	writer := &brokenWriter{header: http.Header{}}
	NewExportHandler(exporter).ExportSignals(writer, exportRequest(t, "/v1/watches/w-1/export"))
	if writer.writes != 1 {
		t.Fatalf("writes = %d", writer.writes)
	}
}
