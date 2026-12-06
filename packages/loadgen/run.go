package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"
)

const (
	termPool       = 100
	searchClients  = 50
	emitBatch      = 500
	emitSenders    = 16
	hostSendsRate  = 60
	tenantParallel = 5
)

const (
	canaryPollInterval  = 250 * time.Millisecond
	counterPollInterval = 250 * time.Millisecond
	indexCheckInterval  = 30 * time.Second
)

type RunSettings struct {
	Signals      int
	Rate         int
	Tenants      int
	Watches      int
	Endpoints    Endpoints
	Jetstream    string
	HookURL      string
	StageMetrics map[string]string
	DrainBound   time.Duration
	SearchRate   int
	StallBound   time.Duration
	Progress     io.Writer
	JournalPath  string
}

type Expectation struct {
	PerTenant  [][]string
	Deliveries int
}

func (e Expectation) Rows() int {
	rows := 0
	for _, urls := range e.PerTenant {
		rows += len(urls)
	}
	return rows
}

func buildTerms(count int) []string {
	terms := make([]string, 0, count)
	for index := range count {
		terms = append(terms, fmt.Sprintf("loadterm%03d", index))
	}
	return terms
}

func openTenants(settings RunSettings, run string, pool []string, random *rand.Rand) ([]*Tenant, error) {
	tenants := make([]*Tenant, settings.Tenants)
	choices := make([][]string, settings.Tenants)
	for index := range choices {
		choices[index] = pickTerms(pool, settings.Watches, random)
	}
	failures := make([]error, settings.Tenants)
	limit := make(chan struct{}, tenantParallel)
	var group sync.WaitGroup
	for index := range tenants {
		group.Go(func() {
			limit <- struct{}{}
			defer func() { <-limit }()
			tenants[index], failures[index] = prepareTenant(settings, run, index, choices[index])
		})
	}
	group.Wait()
	return tenants, errors.Join(failures...)
}

func prepareTenant(settings RunSettings, run string, index int, terms []string) (*Tenant, error) {
	tenant, err := openTenant(settings.Endpoints, index+1, run)
	if err != nil {
		return nil, err
	}
	if index > 0 {
		return tenant, tenant.createWatches(settings.Endpoints, terms, "")
	}
	return tenant, tenant.createWatches(settings.Endpoints, append(terms, alertTerm), settings.HookURL)
}

func pickTerms(pool []string, count int, random *rand.Rand) []string {
	order := random.Perm(len(pool))
	picked := make([]string, 0, count)
	for _, index := range order[:min(count, len(pool))] {
		picked = append(picked, pool[index])
	}
	return picked
}

func expectIndexed(tenants []*Tenant, posts []Post) Expectation {
	expectation := Expectation{PerTenant: make([][]string, len(tenants))}
	for index, tenant := range tenants {
		expectation.PerTenant[index] = expectForTenant(tenant.Terms, posts)
	}
	if len(tenants) > 0 && slices.Contains(tenants[0].Terms, alertTerm) {
		expectation.Deliveries = len(expectForTenant([]string{alertTerm}, posts))
	}
	return expectation
}

func expectForTenant(terms []string, posts []Post) []string {
	watched := map[string]bool{}
	for _, term := range terms {
		watched[term] = true
	}
	seen := map[string]bool{}
	var urls []string
	for _, post := range posts {
		if (watched[post.Term] || post.Term == canaryTerm) && !seen[post.URL()] {
			seen[post.URL()] = true
			urls = append(urls, post.URL())
		}
	}
	return urls
}

func emit(ctx context.Context, client *http.Client, settings RunSettings, posts []Post) (time.Duration, error) {
	started := time.Now()
	sendContext, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	batches := make(chan []Post, emitSenders)
	var group sync.WaitGroup
	for range emitSenders {
		group.Go(func() {
			for batch := range batches {
				if err := sendBatch(sendContext, client, settings.Jetstream, batch); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	paceBatches(sendContext, settings.Rate, posts, batches)
	close(batches)
	group.Wait()
	if err := context.Cause(sendContext); err != nil {
		return 0, err
	}
	return time.Since(started), nil
}

func paceBatches(ctx context.Context, rate int, posts []Post, batches chan<- []Post) {
	started := time.Now()
	for offset := 0; offset < len(posts); offset += emitBatch {
		due := started.Add(time.Duration(float64(time.Second) * float64(offset) / float64(rate)))
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(due)):
		}
		select {
		case <-ctx.Done():
			return
		case batches <- posts[offset:min(offset+emitBatch, len(posts))]:
		}
	}
}
