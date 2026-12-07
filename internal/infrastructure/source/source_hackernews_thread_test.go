package source

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type threadServer struct {
	mutex     sync.Mutex
	submitted []int64
	items     map[int64]string
	status    int
}

func (s *threadServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.status != 0 {
		writer.WriteHeader(s.status)
		return
	}
	if request.URL.Path == "/user/whoishiring.json" {
		fmt.Fprintf(writer, `{"id":"whoishiring","submitted":%s}`, formatIDs(s.submitted))
		return
	}
	id, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/item/"), ".json"), 10, 64)
	body, isKnown := s.items[id]
	if !isKnown {
		body = "null"
	}
	fmt.Fprint(writer, body)
}

func formatIDs(ids []int64) string {
	texts := make([]string, len(ids))
	for index, id := range ids {
		texts[index] = strconv.FormatInt(id, 10)
	}
	return "[" + strings.Join(texts, ",") + "]"
}

func buildStory(id int64, title string, childIDs ...int64) string {
	return fmt.Sprintf(`{"id":%d,"type":"story","by":"whoishiring","time":1772000000,"title":%q,"kids":%s}`, id, title, formatIDs(childIDs))
}

func startThreads(t *testing.T, server *threadServer) (*HackerNewsThreadConnector, *memorySeen) {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	dependencies, _, _ := newDependencies(newFakeClock())
	seen := &memorySeen{seen: map[string]bool{}}
	settings := ThreadSettings{
		BaseURL: httpServer.URL, PollInterval: time.Hour,
		Selectors: []ThreadSelector{{Author: "whoishiring", TitlePattern: regexp.MustCompile(`^Ask HN: Who is hiring`)}},
	}
	return NewHackerNewsThreadConnector(settings, dependencies, seen), seen
}

func collectIDs(items []ingestion.SourceItem) []string {
	ids := []string{}
	for _, item := range items {
		ids = append(ids, item.ExternalID)
	}
	return ids
}

func TestHackerNewsThreadConnector_Poll_TopLevelOnly(t *testing.T) {
	server := &threadServer{submitted: []int64{300, 200}, items: map[int64]string{
		300: buildStory(300, "Ask HN: Who wants to be hired? (March 2026)"),
		200: buildStory(200, "Ask HN: Who is hiring? (March 2026)", 201, 202),
		201: `{"id":201,"type":"comment","by":"acme","time":1772000100,"parent":200,"kids":[203],"text":"Acme Labs | Go engineer | Remote<p>We use Kafka</p>"}`,
		202: `{"id":202,"type":"comment","by":"beta","time":1772000200,"parent":200,"text":"Beta builds things in Go"}`,
		203: `{"id":203,"type":"comment","by":"curious","time":1772000300,"parent":201,"text":"Is it remote?"}`,
	}}
	connector, seen := startThreads(t, server)
	followed := followedThreads{}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), followed, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(collectIDs(items), []string{"201", "202"}) || followed["whoishiring"] != 200 {
		t.Fatalf("items = %v, followed = %v", collectIDs(items), followed)
	}
	first := items[0]
	if first.Text != "Acme Labs | Go engineer | Remote We use Kafka" || first.URL != "https://news.ycombinator.com/item?id=201" || first.Cursor != "" {
		t.Fatalf("first = %+v", first)
	}
	if first.Attributes[signal.AttributeOrganization] != "Acme Labs" || items[1].Attributes != nil {
		t.Fatalf("attributes = %v, %v", first.Attributes, items[1].Attributes)
	}
	if len(seen.seen) != 2 || connector.Name() != "thread" || connector.Source() != signal.SourceThread {
		t.Fatalf("seen = %v", seen.seen)
	}
	items = nil
	if err := connector.poll(context.Background(), followed, collectEmit(&items)); err != nil || len(items) != 0 {
		t.Fatalf("second poll items = %v, error = %v", collectIDs(items), err)
	}
}

func TestHackerNewsThreadConnector_Poll_SwitchesToNewerThread(t *testing.T) {
	server := &threadServer{submitted: []int64{200}, items: map[int64]string{
		200: buildStory(200, "Ask HN: Who is hiring? (March 2026)", 201),
		201: `{"id":201,"type":"comment","time":1772000100,"text":"March job"}`,
	}}
	connector, _ := startThreads(t, server)
	followed := followedThreads{}
	if err := connector.poll(context.Background(), followed, collectEmit(new([]ingestion.SourceItem))); err != nil {
		t.Fatal(err)
	}
	server.mutex.Lock()
	server.submitted = []int64{400, 350, 200}
	server.items[400] = buildStory(400, "Ask HN: Who is hiring? (April 2026)", 401)
	server.items[350] = `{"id":350,"type":"story","title":"Ask HN: Who is hiring? (dead)","dead":true}`
	server.items[401] = `{"id":401,"type":"comment","time":1774600000,"text":"April job"}`
	server.mutex.Unlock()
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), followed, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(collectIDs(items), []string{"401"}) || followed["whoishiring"] != 400 {
		t.Fatalf("items = %v, followed = %v", collectIDs(items), followed)
	}
}

func TestHackerNewsThreadConnector_Poll_KeepsFollowedThread(t *testing.T) {
	server := &threadServer{submitted: []int64{250, 200}, items: map[int64]string{
		250: buildStory(250, "Ask HN: Freelancer? Seeking freelancer?"),
		200: buildStory(200, "Ask HN: Who is hiring? (March 2026)", 201),
	}}
	connector, _ := startThreads(t, server)
	followed := followedThreads{"whoishiring": 200}
	server.items[200] = buildStory(200, "Ask HN: renamed thread")
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), followed, collectEmit(&items)); err != nil || followed["whoishiring"] != 200 {
		t.Fatalf("followed = %v, error = %v", followed, err)
	}
}

func TestHackerNewsThreadConnector_Poll_DeletedComment(t *testing.T) {
	server := &threadServer{submitted: []int64{200}, items: map[int64]string{
		200: buildStory(200, "Ask HN: Who is hiring? (March 2026)", 201, 202, 203),
		201: `{"id":201,"type":"comment","deleted":true}`,
		202: `{"id":202,"type":"comment","dead":true,"text":"spam"}`,
	}}
	connector, seen := startThreads(t, server)
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), followedThreads{}, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	if len(items) != 0 || len(seen.seen) != 3 {
		t.Fatalf("items = %v, seen = %d", collectIDs(items), len(seen.seen))
	}
}

func TestHackerNewsThreadConnector_Poll_NoMatchingStory(t *testing.T) {
	server := &threadServer{submitted: []int64{300}, items: map[int64]string{300: buildStory(300, "Ask HN: Who wants to be hired?")}}
	connector, _ := startThreads(t, server)
	followed := followedThreads{}
	if err := connector.poll(context.Background(), followed, collectEmit(new([]ingestion.SourceItem))); err != nil || len(followed) != 0 {
		t.Fatalf("followed = %v, error = %v", followed, err)
	}
}

func TestHackerNewsThreadConnector_Poll_Errors(t *testing.T) {
	var failed *PollError
	failing := &threadServer{status: http.StatusInternalServerError}
	connector, seen := startThreads(t, failing)
	if err := connector.poll(context.Background(), followedThreads{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("user error = %v", err)
	}
	working := &threadServer{submitted: []int64{200}, items: map[int64]string{
		200: buildStory(200, "Ask HN: Who is hiring?", 201),
		201: `{"id":201,"type":"comment","time":1772000100,"text":"job"}`,
	}}
	connector, seen = startThreads(t, working)
	seen.listError = errEmit
	if err := connector.poll(context.Background(), followedThreads{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("list error = %v", err)
	}
	seen.listError, seen.saveError = nil, errEmit
	if err := connector.poll(context.Background(), followedThreads{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("save error = %v", err)
	}
	seen.saveError = nil
	seen.seen = map[string]bool{}
	emitFails := func(context.Context, []ingestion.SourceItem) error { return errEmit }
	if err := connector.poll(context.Background(), followedThreads{}, emitFails); !errors.Is(err, errEmit) {
		t.Fatalf("emit error = %v", err)
	}
}

func TestHackerNewsThreadConnector_Poll_ItemErrors(t *testing.T) {
	var failed *PollError
	broken := &threadServer{submitted: []int64{200}, items: map[int64]string{200: "{"}}
	connector, _ := startThreads(t, broken)
	if err := connector.poll(context.Background(), followedThreads{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("story error = %v", err)
	}
	brokenComment := &threadServer{submitted: []int64{200}, items: map[int64]string{
		200: buildStory(200, "Ask HN: Who is hiring?", 201), 201: "{",
	}}
	connector, _ = startThreads(t, brokenComment)
	if err := connector.poll(context.Background(), followedThreads{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("comment error = %v", err)
	}
}

func TestHackerNewsThreadConnector_Stream_StopsOnEmitError(t *testing.T) {
	server := &threadServer{submitted: []int64{200}, items: map[int64]string{
		200: buildStory(200, "Ask HN: Who is hiring?", 201),
		201: `{"id":201,"type":"comment","time":1772000100,"text":"job"}`,
	}}
	connector, _ := startThreads(t, server)
	err := connector.Stream(context.Background(), "", func(context.Context, []ingestion.SourceItem) error { return errEmit })
	if !errors.Is(err, errEmit) {
		t.Fatalf("error = %v", err)
	}
}

func TestExtractThreadOrganization_Cases(t *testing.T) {
	cases := []struct {
		text         string
		organization string
		isFound      bool
	}{
		{text: "Acme | Go | Remote<p>details</p>", organization: "Acme", isFound: true},
		{text: "<a href=\"https://acme.dev\">Acme &amp; Co</a> | Go", organization: "Acme & Co", isFound: true},
		{text: "No separator here<p>a | b</p>", isFound: false},
		{text: " | Go", isFound: false},
	}
	for _, testCase := range cases {
		organization, isFound := extractThreadOrganization(testCase.text)
		if organization != testCase.organization || isFound != testCase.isFound {
			t.Fatalf("%q: organization = %q, found = %v", testCase.text, organization, isFound)
		}
	}
}

func TestCollectNewerSubmissions_StopsAtFollowedThread(t *testing.T) {
	if got := collectNewerSubmissions([]int64{30, 20, 10}, 20); !slices.Equal(got, []int64{30, 20}) {
		t.Fatalf("candidates = %v, want [30 20]", got)
	}
}
