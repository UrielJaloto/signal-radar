package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

const (
	termPool       = 100
	searchClients  = 50
	emitBatch      = 500
	hostSendsRate  = 60
	tenantParallel = 5
)

const (
	counterPollInterval = 2 * time.Second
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
	hookURL := ""
	if index == 0 {
		hookURL = settings.HookURL
	}
	return tenant, tenant.createWatches(settings.Endpoints, terms, hookURL)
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
	if len(tenants) > 0 && len(tenants[0].Terms) > 0 {
		expectation.Deliveries = len(expectForTenant(tenants[0].Terms[:1], posts))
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
		if watched[post.Term] && !seen[post.URL()] {
			seen[post.URL()] = true
			urls = append(urls, post.URL())
		}
	}
	return urls
}

func emit(ctx context.Context, client *http.Client, settings RunSettings, posts []Post) (time.Duration, error) {
	started := time.Now()
	interval := time.Duration(float64(time.Second) * emitBatch / float64(settings.Rate))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for offset := 0; offset < len(posts); offset += emitBatch {
		if err := sendBatch(ctx, client, settings.Jetstream, posts[offset:min(offset+emitBatch, len(posts))]); err != nil {
			return 0, err
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
		}
	}
	return time.Since(started), nil
}
