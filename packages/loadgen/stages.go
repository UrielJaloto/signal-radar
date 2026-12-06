package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

var stageOrder = []string{"ingest", "match", "enrich", "index", "alert"}

var stageCounters = map[string]counter{
	"ingest": {metric: "radar_signals_ingested_total"},
	"match":  {metric: "radar_signals_matched_total"},
	"enrich": {metric: "radar_classifier_duration_seconds_count"},
	"index":  {metric: "radar_signals_indexed_total"},
	"alert":  {metric: "radar_webhook_deliveries_total", label: `status="succeeded"`},
}

var stageLabels = map[string]string{
	"ingest": "ingested", "match": "matched", "enrich": "classified", "index": "indexed", "alert": "webhooks delivered",
}

const defaultStageMetrics = "ingest=https://localhost:19101/metrics,match=https://localhost:19102/metrics,enrich=https://localhost:19103/metrics," +
	"index=https://localhost:19104/metrics,alert=https://localhost:19105/metrics"

var deliverablePorts = []string{"", "443", "8443"}

type counter struct {
	metric string
	label  string
}

type StageCounts map[string]float64

func ParseStageEndpoints(value string) (map[string]string, error) {
	endpoints := map[string]string{}
	for pair := range strings.SplitSeq(value, ",") {
		stage, address, isPair := strings.Cut(strings.TrimSpace(pair), "=")
		if _, isKnown := stageCounters[stage]; !isPair || !isKnown {
			return nil, fmt.Errorf("stage metrics %q: want <stage>=<url> with a stage of %s", pair, strings.Join(stageOrder, ", "))
		}
		endpoints[stage] = address
	}
	return endpoints, nil
}

func ParseCounter(exposition io.Reader, wanted counter) float64 {
	var total float64
	scanner := bufio.NewScanner(exposition)
	for scanner.Scan() {
		line := scanner.Text()
		name := strings.FieldsFunc(line, func(character rune) bool { return character == '{' || character == ' ' })
		fields := strings.Fields(line)
		if len(name) == 0 || name[0] != wanted.metric || !strings.Contains(line, wanted.label) {
			continue
		}
		if value, err := strconv.ParseFloat(fields[len(fields)-1], 64); err == nil {
			total += value
		}
	}
	return total
}

func readStageCounts(client *http.Client, endpoints map[string]string) StageCounts {
	counts := StageCounts{}
	for stage, address := range endpoints {
		response, err := client.Get(address)
		if err != nil {
			continue
		}
		counts[stage] = ParseCounter(response.Body, stageCounters[stage])
		response.Body.Close()
	}
	return counts
}

func (c StageCounts) Since(before StageCounts) StageCounts {
	delta := StageCounts{}
	for stage, value := range c {
		delta[stage] = value - before[stage]
	}
	return delta
}

func preflight(client *http.Client, settings RunSettings) error {
	var problems []error
	hook, err := url.Parse(settings.HookURL)
	if err != nil || hook.Scheme != "https" || !slices.Contains(deliverablePorts, hook.Port()) {
		problems = append(problems, fmt.Errorf("hook url %q: alert destinations must be https on port 443 or 8443", settings.HookURL))
	}
	checks := map[string]string{"api": settings.Endpoints.PublicURL + "/auth/login", "jetstream": settings.Jetstream + "/subscribe"}
	for stage, address := range settings.StageMetrics {
		checks[stage+" metrics"] = address
	}
	for name, address := range checks {
		if err := probe(client, address); err != nil {
			problems = append(problems, fmt.Errorf("%s: %w", name, err))
		}
	}
	return errors.Join(problems...)
}

func probe(client *http.Client, address string) error {
	request, err := http.NewRequest(http.MethodGet, address, nil)
	if err != nil {
		return err
	}
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	response, err := transport.RoundTrip(request)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode >= http.StatusInternalServerError {
		return fmt.Errorf("status %d", response.StatusCode)
	}
	return nil
}
