package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"text/tabwriter"
	"time"
)

type Report struct {
	Emitted        int
	EmitDuration   time.Duration
	VerifiedAfter  time.Duration
	EndToEnd       []time.Duration
	Searches       []time.Duration
	SearchErrors   int
	ProduceP99     float64
	Stages         StageCounts
	CorrectnessErr error
}

func Run(ctx context.Context, settings RunSettings, receiver *WebhookReceiver) (Report, error) {
	browser, err := newBrowser(settings.Endpoints, 0)
	if err != nil {
		return Report{}, fmt.Errorf("opening browser: %w", err)
	}
	if err := preflight(browser, settings); err != nil {
		return Report{}, fmt.Errorf("preflight: %w", err)
	}
	journal := tenantJournal{path: settings.JournalPath}
	if err := closeLeftovers(settings.Endpoints, journal); err != nil {
		return Report{}, err
	}
	started := time.Now()
	random := rand.New(rand.NewPCG(uint64(started.UnixNano()), uint64(settings.Shape.Signals)))
	runID := fmt.Sprintf("load%d", started.Unix())
	tenants, err := openTenants(settings, runID, buildTerms(termPool), random)
	defer closeRun(settings.Endpoints, journal, tenants)
	if err := errors.Join(err, journal.recordTenants(tenants)); err != nil {
		return Report{}, err
	}
	for _, tenant := range tenants {
		receiver.ExpectRule(tenant.RuleID)
	}
	plan := PostPlan{Run: runID, Seed: [2]uint64{uint64(started.UnixNano()), ^uint64(settings.Shape.Signals)}, Signals: settings.Shape.Signals, Rate: settings.Shape.Rate}
	return measureRun(ctx, plan, BuildCanary(runID, collectTerms(tenants)), &runner{settings: settings, tenants: tenants, receiver: receiver})
}

func measureRun(ctx context.Context, plan PostPlan, canary Post, run *runner) (Report, error) {
	posts := append(plan.Posts(), canary)
	browser, err := newBrowser(run.settings.Endpoints, 0)
	if err != nil {
		return Report{}, fmt.Errorf("opening browser: %w", err)
	}
	run.expectation, run.measurements, run.browser = expectIndexed(run.tenants, posts), newMeasurements(), browser
	before := readStageCounts(run.browser, run.settings.StageMetrics)
	if err := run.awaitWatchesActive(ctx, canary); err != nil {
		return Report{}, err
	}
	searchContext, stopSearches := context.WithCancel(ctx)
	searchers := run.startSearchers(searchContext)
	progressContext, stopProgress := context.WithCancel(ctx)
	defer stopProgress()
	go run.reportProgress(progressContext, before, time.Now())
	emitStarted := time.Now()
	took, err := emit(ctx, run.browser, run.settings.Jetstream, plan)
	if err != nil {
		stopSearches()
		return Report{}, err
	}
	indexed := run.awaitIndexed(ctx, before)
	stopSearches()
	searchers.Wait()
	delivered := run.receiver.AwaitDeliveries(ctx, run.expectation.Deliveries, deliveryBound(run.settings.DrainBound, run.expectation.Deliveries))
	report := run.report(len(posts), took, errors.Join(indexed, delivered))
	report.VerifiedAfter = time.Since(emitStarted)
	report.Stages = readStageCounts(run.browser, run.settings.StageMetrics).Since(before)
	return report, nil
}

func collectTerms(tenants []*Tenant) []string {
	var terms []string
	for _, tenant := range tenants {
		terms = append(terms, tenant.Terms...)
	}
	slices.Sort(terms)
	return slices.Compact(terms)
}

func closeLeftovers(endpoints Endpoints, journal tenantJournal) error {
	leftovers, err := journal.readLeftovers()
	if err != nil {
		return err
	}
	closeTenants(endpoints, leftovers)
	return journal.clear()
}

func closeRun(endpoints Endpoints, journal tenantJournal, tenants []*Tenant) {
	closeTenants(endpoints, tenants)
	_ = journal.clear()
}

func closeTenants(endpoints Endpoints, tenants []*Tenant) {
	for _, tenant := range tenants {
		if tenant != nil {
			_ = tenant.close(endpoints)
		}
	}
}

func (r *runner) report(emitted int, took time.Duration, correctness error) Report {
	r.measurements.mutex.Lock()
	defer r.measurements.mutex.Unlock()
	return Report{
		Emitted: emitted, EmitDuration: took, EndToEnd: r.measurements.endToEnd, Searches: r.measurements.searches,
		SearchErrors: r.measurements.errorCount, ProduceP99: r.produceP99(), CorrectnessErr: correctness,
	}
}

func (r *runner) produceP99() float64 {
	address, hasIngest := r.settings.StageMetrics["ingest"]
	if !hasIngest {
		return 0
	}
	response, err := r.browser.Get(address)
	if err != nil {
		return 0
	}
	defer response.Body.Close()
	return HistogramQuantile(0.99, ParseBuckets(response.Body, "radar_producer_latency_seconds"))
}

func (r Report) Write(output io.Writer) {
	table := tabwriter.NewWriter(output, 0, 0, 2, ' ', 0)
	rate := float64(r.Emitted) / max(r.EmitDuration.Seconds(), 0.001)
	fmt.Fprintf(table, "metric\tvalue\n")
	fmt.Fprintf(table, "emit rate achieved\t%.0f signals/s\n", rate)
	fmt.Fprintf(table, "emitted and verified in\t%s\n", r.VerifiedAfter.Round(time.Millisecond))
	fmt.Fprintf(table, "end-to-end p50 / p95 / p99\t%s / %s / %s\n", Percentile(r.EndToEnd, 50), Percentile(r.EndToEnd, 95), Percentile(r.EndToEnd, 99))
	fmt.Fprintf(table, "produce latency p99\t%.0f ms\n", r.ProduceP99*1000)
	fmt.Fprintf(table, "search p95\t%s\n", Percentile(r.Searches, 95))
	fmt.Fprintf(table, "search errors\t%d\n", r.SearchErrors)
	fmt.Fprintf(table, "emitted\t%d\n", r.Emitted)
	for _, stage := range stageOrder {
		if count, isMeasured := r.Stages[stage]; isMeasured {
			fmt.Fprintf(table, "%s\t%.0f\n", stageLabels[stage], count)
		}
	}
	_ = table.Flush()
}
