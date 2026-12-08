//go:build integration

package e2e

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	discoveryBound  = 2 * time.Minute
	boardInterval   = "5s"
	jobPostingTitle = "Senior Go Engineer"
)

type boardServer struct {
	server   *httptest.Server
	mutex    sync.Mutex
	postings map[string]string
}

func startBoards(certificates certificateFiles) *boardServer {
	fake := &boardServer{postings: map[string]string{}}
	fake.server = httptest.NewUnstartedServer(http.HandlerFunc(fake.serve))
	fake.server.TLS = certificates.serverConfig()
	fake.server.StartTLS()
	return fake
}

func (b *boardServer) serve(writer http.ResponseWriter, request *http.Request) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	body, isKnown := b.postings[request.URL.Path]
	if !isKnown {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	fmt.Fprint(writer, body)
}

func (b *boardServer) Publish(path, body string) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.postings[path] = body
}

func (b *boardServer) Template(format string) string {
	return format + "=" + b.server.URL + "/" + format + "/{slug}"
}

func greenhouseBoard(slug, term string, isOpen bool) string {
	if !isOpen {
		return `{"jobs":[]}`
	}
	return fmt.Sprintf(`{"jobs":[{"id":4001,"title":%q,"absolute_url":"https://boards.greenhouse.io/%s/jobs/4001","location":{"name":"Remote"},"content":"Build %s services. greenhousemarker","updated_at":"2026-11-19T10:00:00Z"}]}`,
		jobPostingTitle, slug, term)
}

func leverBoard(slug, term string, isOpen bool) string {
	if !isOpen {
		return `[]`
	}
	return fmt.Sprintf(`[{"id":"lever-1","text":%q,"hostedUrl":"https://jobs.lever.co/%s/lever-1","categories":{"location":"Remote"},"descriptionPlain":"Build %s services.","createdAt":1763546400000}]`,
		jobPostingTitle, slug, term)
}

func exportLines(t *testing.T, tenant *Tenant, watchID string) []string {
	t.Helper()
	status, body := tenant.Call(t, http.MethodGet, "/v1/watches/"+watchID+"/export?format=jsonl", nil)
	if status != http.StatusOK {
		t.Fatalf("export: %d %s", status, body)
	}
	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(body))
	for scanner.Scan() {
		if line := strings.TrimSpace(scanner.Text()); line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestE2E_StructuredSources_DiscoverFoldAlertExportWithdraw(t *testing.T) {
	boards := startBoards(suite.certificates)
	t.Cleanup(boards.server.Close)
	slug := "acme-" + strings.ToLower(newRunID(t))
	boards.Publish("/lever/"+slug, leverBoard(slug, "", false))
	stack := newStack(t, StackOptions{
		Sources: "hackernews,document",
		Settings: map[string]map[string]string{"radar-ingest": {
			"RADAR_DOCUMENT_URL_TEMPLATES": boards.Template("greenhouse") + "," + boards.Template("lever"),
			"RADAR_DOCUMENT_TARGETS":       "lever:" + slug, "RADAR_DOCUMENT_POLL_INTERVAL": boardInterval,
			"RADAR_TARGET_PROBE_INTERVAL": boardInterval,
		}},
	})
	stack.Classifier.AnswerWith(func(text string) string {
		return fmt.Sprintf(`{"topics":["go"],"sentiment":"positive","is_job_posting":%t,"summary":"e2e","language":"en"}`, strings.Contains(text, "greenhousemarker"))
	})
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, "board")
	watchID := tenant.CreateWatch(t, term)
	path := stack.HookPath("board")
	status, body := tenant.Call(t, http.MethodPost, "/v1/alert-rules", map[string]any{
		"watch_id": watchID, "kind": "match", "destination": stack.HookURL("board"), "filters": map[string]any{"is_job_posting_only": true},
	})
	if status != http.StatusCreated {
		t.Fatalf("create rule: %d %s", status, body)
	}
	pause(testContext(t), matchPropagation)
	boards.Publish("/greenhouse/"+slug, greenhouseBoard(slug, term, true))
	boards.Publish("/lever/"+slug, leverBoard(slug, term, true))
	stack.HackerNews.PushStory("We are hiring, apply at https://boards.greenhouse.io/" + slug + "/jobs/4001")

	t.Run("the linked board is discovered, probed and turned active", func(t *testing.T) {
		var listed []byte
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("greenhouse targets: %s", listed)
			}
		})
		eventually(t, discoveryBound, "greenhouse board never became active", func() bool {
			var status int
			status, listed = tenant.Call(t, http.MethodGet, "/v1/targets?state=active&format=greenhouse", nil)
			return status == http.StatusOK && isFoundTarget(listed, slug)
		})
	})
	t.Run("the posting seen on both boards is folded into one signal", func(t *testing.T) {
		filters := url.Values{"q": {term}}
		eventually(t, discoveryBound, "postings never folded", func() bool {
			found := tenant.SearchSignals(t, filters)
			return len(found) == 1 && len(found[0].Sources) == 2
		})
		folded := tenant.SearchSignals(t, filters)[0]
		if folded.Status != "new" || len(folded.URLs) != 2 {
			t.Fatalf("folded = %+v", folded)
		}
	})
	t.Run("one webhook fires for the posting", func(t *testing.T) {
		eventually(t, retryBound, "webhook never arrived", func() bool { return len(stack.Receiver.Requests(path)) >= 1 })
		pause(testContext(t), matchPropagation)
		if hooks := stack.Receiver.Requests(path); len(hooks) != 1 {
			t.Fatalf("received %d webhooks, want 1", len(hooks))
		}
	})
	t.Run("export returns the posting once", func(t *testing.T) {
		if lines := exportLines(t, tenant, watchID); len(lines) != 1 || !strings.Contains(lines[0], jobPostingTitle) {
			t.Fatalf("export = %v", lines)
		}
	})
	t.Run("a posting gone from both boards twice is withdrawn and no longer exported", func(t *testing.T) {
		boards.Publish("/greenhouse/"+slug, greenhouseBoard(slug, term, false))
		boards.Publish("/lever/"+slug, leverBoard(slug, term, false))
		eventually(t, discoveryBound, "posting never withdrawn", func() bool {
			found := tenant.SearchSignals(t, url.Values{"q": {term}})
			return len(found) == 1 && found[0].Status == "withdrawn"
		})
		if lines := exportLines(t, tenant, watchID); len(lines) != 0 {
			t.Fatalf("export after withdrawal = %v", lines)
		}
	})
}

type listedTarget struct {
	Reference string `json:"reference"`
	Origin    string `json:"origin"`
}

func isFoundTarget(listed []byte, reference string) bool {
	var page struct {
		Items []listedTarget `json:"items"`
	}
	if json.Unmarshal(listed, &page) != nil {
		return false
	}
	return slices.ContainsFunc(page.Items, func(item listedTarget) bool {
		return item.Reference == reference && slices.Contains([]string{"discovered", "probed"}, item.Origin)
	})
}
