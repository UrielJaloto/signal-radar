package main

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const (
	termPool       = 100
	searchClients  = 50
	emitBatch      = 1000
	idleAPIConns   = 16
	hostSendsRate  = 60
	tenantParallel = 5
)

const (
	canaryPollInterval  = 250 * time.Millisecond
	counterPollInterval = 250 * time.Millisecond
	indexCheckInterval  = 30 * time.Second
)

type RunSettings struct {
	Shape        LoadShape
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

type LoadShape struct {
	Signals int
	Rate    int
	Tenants int
	Watches int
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
	tenants := make([]*Tenant, settings.Shape.Tenants)
	choices := make([][]string, settings.Shape.Tenants)
	for index := range choices {
		choices[index] = pickTerms(pool, settings.Shape.Watches, random)
	}
	failures := make([]error, settings.Shape.Tenants)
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
		expectation.PerTenant[index] = collectTenantExpectations(tenant.Terms, posts)
	}
	if len(tenants) > 0 && slices.Contains(tenants[0].Terms, alertTerm) {
		expectation.Deliveries = len(collectTenantExpectations([]string{alertTerm}, posts))
	}
	return expectation
}

func collectTenantExpectations(terms []string, posts []Post) []string {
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
