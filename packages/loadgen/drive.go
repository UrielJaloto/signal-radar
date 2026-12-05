package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

type Measurements struct {
	mutex      sync.Mutex
	searches   []time.Duration
	endToEnd   []time.Duration
	firstSeen  map[string]bool
	errorCount int
}

func newMeasurements() *Measurements {
	return &Measurements{firstSeen: map[string]bool{}}
}

func (m *Measurements) recordSearch(page signalPage, took time.Duration, err error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if err != nil {
		m.errorCount++
		return
	}
	m.searches = append(m.searches, took)
	now := time.Now()
	for _, item := range page.Items {
		if !m.firstSeen[item.URL] {
			m.firstSeen[item.URL] = true
			m.endToEnd = append(m.endToEnd, now.Sub(item.PublishedAt))
		}
	}
}

type runner struct {
	settings     RunSettings
	tenants      []*Tenant
	expectation  Expectation
	measurements *Measurements
	browser      *http.Client
}

func sendBatch(ctx context.Context, client *http.Client, jetstream string, posts []Post) error {
	encoded, _ := json.Marshal(posts)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, jetstream+"/posts", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("sending posts: %w", err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("sending posts: status %d", response.StatusCode)
	}
	return nil
}

func (r *runner) startSearchers(ctx context.Context) *sync.WaitGroup {
	var group sync.WaitGroup
	for client := range searchClients {
		group.Go(func() { r.search(ctx, uint64(client)) })
	}
	return &group
}

func (r *runner) search(ctx context.Context, seed uint64) {
	random := rand.New(rand.NewPCG(seed, 7))
	browser := newBrowser(r.settings.Endpoints, 0)
	for ctx.Err() == nil {
		tenant := r.tenants[random.IntN(len(r.tenants))]
		started := time.Now()
		page, err := tenant.search(browser, r.settings.Endpoints, tenant.Terms[random.IntN(len(tenant.Terms))], "")
		r.measurements.recordSearch(page, time.Since(started), err)
	}
}

func (r *runner) awaitIndexed(ctx context.Context) error {
	deadline, cancel := context.WithTimeout(ctx, r.settings.DrainBound)
	defer cancel()
	for {
		problems := r.checkTenants()
		if problems == nil {
			return nil
		}
		select {
		case <-deadline.Done():
			return problems
		case <-time.After(5 * time.Second):
		}
	}
}

func (r *runner) checkTenants() error {
	var problems []error
	for index, tenant := range r.tenants {
		indexed, err := tenant.indexedURLs(r.browser, r.settings.Endpoints)
		if err == nil {
			err = CheckIndexed(r.expectation.PerTenant[index], indexed)
		}
		if err != nil {
			problems = append(problems, fmt.Errorf("tenant %d: %w", index+1, err))
		}
	}
	return errors.Join(problems...)
}
