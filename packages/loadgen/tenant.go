package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"
)

type Tenant struct {
	Key      string
	Terms    []string
	RuleID   string
	WatchIDs []string
}

type signalPage struct {
	Items      []signalItem `json:"items"`
	NextCursor string       `json:"next_cursor"`
}

type signalItem struct {
	URL         string    `json:"url"`
	PublishedAt time.Time `json:"published_at"`
}

type tenantSession struct {
	browser   *http.Client
	endpoints Endpoints
	csrf      string
}

type apiCall struct {
	method        string
	path          string
	authorization string
	body          any
	want          int
}

func (s tenantSession) sendCall(call apiCall, into any) error {
	encoded, err := json.Marshal(call.body)
	if err != nil {
		return err
	}
	request, err := http.NewRequest(call.method, s.endpoints.PublicURL+call.path, bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	if call.authorization != "" {
		request.Header.Set("Authorization", call.authorization)
	} else {
		request.Header.Set("X-CSRF-Token", s.csrf)
	}
	response, err := s.browser.Do(request)
	return readJSON(response, err, call.want, into)
}

func openTenant(endpoints Endpoints, sequence int, run string) (*Tenant, error) {
	email := fmt.Sprintf("%s-%d@load.test", run, sequence)
	password := run + "-Passw0rd!"
	browser, err := newBrowser(endpoints, sequence)
	if err != nil {
		return nil, fmt.Errorf("tenant %d: %w", sequence, err)
	}
	if err := createUser(browser, endpoints, email, password); err != nil {
		return nil, fmt.Errorf("tenant %d: %w", sequence, err)
	}
	csrf, err := signIn(browser, endpoints, email, password)
	if err != nil {
		return nil, fmt.Errorf("tenant %d sign in: %w", sequence, err)
	}
	session := tenantSession{browser: browser, endpoints: endpoints, csrf: csrf}
	var issued struct {
		Token string `json:"token"`
	}
	call := apiCall{method: http.MethodPost, path: "/v1/api-keys", body: map[string]any{"name": "load", "scopes": allScopes}, want: http.StatusCreated}
	if err := session.sendCall(call, &issued); err != nil {
		return nil, fmt.Errorf("tenant %d api key: %w", sequence, err)
	}
	return &Tenant{Key: issued.Token}, nil
}

func (t *Tenant) createWatches(endpoints Endpoints, terms []string, hookURL string) error {
	session, err := openSession(endpoints)
	if err != nil {
		return err
	}
	for _, term := range terms {
		var watch struct {
			ID string `json:"id"`
		}
		body := map[string]any{"name": "load " + term, "query": term, "sources": []string{"bluesky"}}
		if err := session.sendCall(apiCall{method: http.MethodPost, path: "/v1/watches", authorization: "ApiKey " + t.Key, body: body, want: http.StatusCreated}, &watch); err != nil {
			return err
		}
		t.WatchIDs = append(t.WatchIDs, watch.ID)
		if hookURL == "" || term != alertTerm {
			continue
		}
		var created struct {
			ID string `json:"id"`
		}
		rule := map[string]any{"watch_id": watch.ID, "kind": "match", "destination": hookURL, "filters": map[string]any{}}
		if err := session.sendCall(apiCall{method: http.MethodPost, path: "/v1/alert-rules", authorization: "ApiKey " + t.Key, body: rule, want: http.StatusCreated}, &created); err != nil {
			return err
		}
		t.RuleID = created.ID
	}
	t.Terms = terms
	return nil
}

func (t *Tenant) close(endpoints Endpoints) error {
	session, err := openSession(endpoints)
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(t.WatchIDs)+1)
	if t.RuleID != "" {
		paths = append(paths, "/v1/alert-rules/"+t.RuleID)
	}
	for _, id := range t.WatchIDs {
		paths = append(paths, "/v1/watches/"+id)
	}
	for _, path := range paths {
		call := apiCall{method: http.MethodDelete, path: path, authorization: "ApiKey " + t.Key, want: http.StatusNoContent}
		if err := session.sendCall(call, nil); err != nil {
			return err
		}
	}
	return nil
}

func (t *Tenant) search(client *http.Client, endpoints Endpoints, term, cursor string) (signalPage, error) {
	filters := url.Values{"q": {term}, "limit": {"100"}}
	if cursor != "" {
		filters.Set("cursor", cursor)
	}
	request, err := http.NewRequest(http.MethodGet, endpoints.PublicURL+"/v1/signals?"+filters.Encode(), nil)
	if err != nil {
		return signalPage{}, err
	}
	request.Header.Set("Authorization", "ApiKey "+t.Key)
	var page signalPage
	response, err := client.Do(request)
	return page, readJSON(response, err, http.StatusOK, &page)
}

func (p signalPage) appendURLs(urls []string) []string {
	for _, item := range p.Items {
		urls = append(urls, item.URL)
	}
	return urls
}

func (t *Tenant) termURLs(client *http.Client, endpoints Endpoints, term string) ([]string, error) {
	var urls []string
	for cursor, isFirst := "", true; isFirst || cursor != ""; isFirst = false {
		page, err := t.search(client, endpoints, term, cursor)
		if err != nil {
			return nil, err
		}
		urls = page.appendURLs(urls)
		cursor = page.NextCursor
	}
	return urls, nil
}

func (t *Tenant) indexedURLs(client *http.Client, endpoints Endpoints) ([]string, error) {
	counts := map[string]int{}
	for _, term := range t.Terms {
		found, err := t.termURLs(client, endpoints, term)
		if err != nil {
			return nil, err
		}
		keepHighestCounts(counts, found)
	}
	var urls []string
	for url, count := range counts {
		urls = append(urls, slices.Repeat([]string{url}, count)...)
	}
	return urls, nil
}

func keepHighestCounts(counts map[string]int, urls []string) {
	found := map[string]int{}
	for _, url := range urls {
		found[url]++
	}
	for url, count := range found {
		counts[url] = max(counts[url], count)
	}
}

func openSession(endpoints Endpoints) (tenantSession, error) {
	browser, err := newBrowser(endpoints, 0)
	return tenantSession{browser: browser, endpoints: endpoints}, err
}
