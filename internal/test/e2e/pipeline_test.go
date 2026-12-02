//go:build integration

package e2e

import (
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"
)

const (
	matchPropagation = 2 * time.Second
	pipelineBound    = 20 * time.Second
	feedBound        = 150 * time.Second
)

func uniqueTerm(stack *Stack, label string) string {
	return "zq" + label + stack.ID
}

func TestE2E_PipelineFlow(t *testing.T) {
	stack := newStack(t, StackOptions{})
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, "flow")
	watchID := tenant.CreateWatch(t, term)
	pause(testContext(t), matchPropagation)
	stack.Jetstream.PushPost("flowauthor", "bluesky launch "+term)
	stack.HackerNews.PushStory("hacker news launch " + term)
	stack.GitHub.PushIssue("github launch " + term)
	stack.Feed.PushItem("feed launch " + term)
	found := tenant.AwaitSignals(t, url.Values{"q": {term}, "watch_id": {watchID}}, 4, feedBound)
	var sources []string
	for _, item := range found {
		sources = append(sources, item.Source)
		if item.URL == "" || item.Sentiment != "positive" || !slices.Equal(item.Topics, []string{"go"}) {
			t.Errorf("signal %s from %s lost its URL or classification: %+v", item.ID, item.Source, item)
		}
	}
	slices.Sort(sources)
	if want := []string{"bluesky", "feed", "github", "hackernews"}; !slices.Equal(sources, want) {
		t.Fatalf("sources = %v, want %v", sources, want)
	}
}

func TestE2E_WatchLifecycle(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	tenant := stack.NewTenant(t)
	term, sentinel := uniqueTerm(stack, "life"), uniqueTerm(stack, "sentinel")
	watchID := tenant.CreateWatch(t, term)
	tenant.CreateWatch(t, sentinel)
	pause(testContext(t), matchPropagation)
	stack.Jetstream.PushPost("lifeauthor", "first "+term)
	tenant.AwaitSignals(t, url.Values{"q": {term}}, 1, pipelineBound)
	if status, body := tenant.Call(t, http.MethodDelete, "/v1/watches/"+watchID, nil); status != http.StatusNoContent {
		t.Fatalf("delete watch: %d %s", status, body)
	}
	pause(testContext(t), matchPropagation)
	stack.Jetstream.PushPost("lifeauthor", "second "+term)
	stack.Jetstream.PushPost("lifeauthor", "after "+sentinel)
	tenant.AwaitSignals(t, url.Values{"q": {sentinel}}, 1, pipelineBound)
	if stored := tenant.SearchSignals(t, url.Values{"q": {term}}); len(stored) != 1 {
		t.Fatalf("deleted watch kept matching: %d rows, want the 1 from before the delete", len(stored))
	}
}

func TestE2E_Deduplication(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	t.Run("repeated event is stored and alerted once", func(t *testing.T) {
		tenant := stack.NewTenant(t)
		term, sentinel := uniqueTerm(stack, "twice"), uniqueTerm(stack, "after")
		watchID := tenant.CreateWatch(t, term)
		tenant.CreateWatch(t, sentinel)
		tenant.CreateRule(t, watchID, stack.HookURL("twice"))
		pause(testContext(t), matchPropagation)
		frame := stack.Jetstream.PushPost("twiceauthor", "repeated "+term)
		stack.Jetstream.PushFrame(frame)
		stack.Jetstream.PushFrame(frame)
		stack.Jetstream.PushPost("twiceauthor", "closing "+sentinel)
		tenant.AwaitSignals(t, url.Values{"q": {sentinel}}, 1, pipelineBound)
		eventually(t, pipelineBound, "webhook for the repeated event never arrived", func() bool { return len(stack.Receiver.Requests(stack.HookPath("twice"))) > 0 })
		if stored := tenant.SearchSignals(t, url.Values{"q": {term}}); len(stored) != 1 {
			t.Fatalf("stored %d rows for one event, want 1", len(stored))
		}
		if hooks := stack.Receiver.Requests(stack.HookPath("twice")); len(hooks) != 1 {
			t.Fatalf("delivered %d webhooks for one event, want 1", len(hooks))
		}
	})
	t.Run("signal matched by three tenants is classified once", func(t *testing.T) {
		term := uniqueTerm(stack, "shared")
		tenants := []*Tenant{stack.NewTenant(t), stack.NewTenant(t), stack.NewTenant(t)}
		for _, tenant := range tenants {
			tenant.CreateWatch(t, term)
		}
		pause(testContext(t), matchPropagation)
		stack.Jetstream.PushPost("sharedauthor", "shared "+term)
		for _, tenant := range tenants {
			if stored := tenant.AwaitSignals(t, url.Values{"q": {term}}, 1, pipelineBound); len(stored) != 1 {
				t.Errorf("tenant %s stored %d rows, want 1", tenant.Email, len(stored))
			}
		}
		if calls := stack.Classifier.CallsFor(term); calls != 1 {
			t.Fatalf("classifier called %d times for one signal, want 1", calls)
		}
	})
}
