//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

type jetstreamServer struct {
	server *httptest.Server
	posts  chan string
}

func startJetstream(certificates certificateFiles) *jetstreamServer {
	fake := &jetstreamServer{posts: make(chan string, 1024)}
	fake.server = httptest.NewUnstartedServer(http.HandlerFunc(fake.serve))
	fake.server.TLS = certificates.serverConfig()
	fake.server.StartTLS()
	return fake
}

func (f *jetstreamServer) serve(writer http.ResponseWriter, request *http.Request) {
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	defer connection.CloseNow()
	ctx := connection.CloseRead(request.Context())
	for {
		select {
		case <-ctx.Done():
			return
		case frame := <-f.posts:
			if err := connection.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
				f.posts <- frame
				return
			}
		}
	}
}

func (f *jetstreamServer) URL() string {
	return "wss://" + strings.TrimPrefix(f.server.URL, "https://")
}

func (f *jetstreamServer) PushPost(author, text string) string {
	now := clock.NewClock().Now()
	record, _ := json.Marshal(map[string]any{"text": text, "langs": []string{"en"}, "createdAt": now.UTC().Format(time.RFC3339)})
	frame := fmt.Sprintf(`{"did":"did:plc:%s","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"%d","record":%s}}`,
		author, now.UnixMicro(), now.UnixNano(), record)
	f.posts <- frame
	return frame
}

func (f *jetstreamServer) PushFrame(frame string) {
	f.posts <- frame
}

const hackerNewsHistory = 1000

type hackerNewsServer struct {
	server  *httptest.Server
	mutex   sync.Mutex
	maxItem int64
	items   map[int64]string
}

func startHackerNews() *hackerNewsServer {
	fake := &hackerNewsServer{maxItem: hackerNewsHistory, items: map[int64]string{}}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.serve))
	return fake
}

func (f *hackerNewsServer) serve(writer http.ResponseWriter, request *http.Request) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if request.URL.Path == "/maxitem.json" {
		fmt.Fprint(writer, f.maxItem)
		return
	}
	id, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/item/"), ".json"), 10, 64)
	body, isKnown := f.items[id]
	switch {
	case !isKnown && id > 0 && id <= hackerNewsHistory:
		body = fmt.Sprintf(`{"id":%d,"type":"comment","by":"e2e","time":1}`, id)
	case !isKnown:
		body = "null"
	}
	fmt.Fprint(writer, body)
}

func (f *hackerNewsServer) PushStory(title string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.maxItem++
	item, _ := json.Marshal(map[string]any{"id": f.maxItem, "type": "story", "by": "e2e", "time": clock.NewClock().Now().Unix(), "title": title})
	f.items[f.maxItem] = string(item)
}

type gitHubServer struct {
	server *httptest.Server
	mutex  sync.Mutex
	events []map[string]any
}

func startGitHub() *gitHubServer {
	fake := &gitHubServer{}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.serve))
	return fake
}

func (f *gitHubServer) serve(writer http.ResponseWriter, _ *http.Request) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	writer.Header().Set("ETag", fmt.Sprintf(`"%d"`, len(f.events)))
	writer.Header().Set("X-RateLimit-Remaining", "5000")
	_ = json.NewEncoder(writer).Encode(f.events)
}

func (f *gitHubServer) PushIssue(title string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	id := strconv.Itoa(len(f.events) + 1)
	event := map[string]any{
		"id": id, "type": "IssuesEvent", "repo": map[string]any{"name": "e2e/radar"}, "actor": map[string]any{"login": "e2e"},
		"payload":    map[string]any{"action": "opened", "issue": map[string]any{"title": title, "html_url": "https://github.com/e2e/radar/issues/" + id}},
		"created_at": clock.NewClock().Now().UTC().Format(time.RFC3339),
	}
	f.events = append([]map[string]any{event}, f.events...)
}

type feedServer struct {
	server *httptest.Server
	mutex  sync.Mutex
	items  []string
}

func startFeed(certificates certificateFiles) *feedServer {
	fake := &feedServer{}
	fake.server = httptest.NewUnstartedServer(http.HandlerFunc(fake.serve))
	fake.server.TLS = certificates.serverConfig()
	fake.server.StartTLS()
	return fake
}

func (f *feedServer) serve(writer http.ResponseWriter, _ *http.Request) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	writer.Header().Set("Content-Type", "application/rss+xml")
	fmt.Fprint(writer, `<?xml version="1.0"?><rss version="2.0"><channel><title>e2e</title>`+strings.Join(f.items, "")+`</channel></rss>`)
}

func (f *feedServer) PushItem(title string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	guid := strconv.Itoa(len(f.items) + 1)
	f.items = append(f.items, fmt.Sprintf(`<item><title>%s</title><link>https://feed.example.com/%s</link><guid>%s-%s</guid><pubDate>%s</pubDate></item>`,
		title, guid, title, guid, clock.NewClock().Now().UTC().Format(time.RFC1123Z)))
}

type classifierServer struct {
	server      *httptest.Server
	mutex       sync.Mutex
	answer      func(text string) string
	failUntil   time.Time
	calls       int
	failedCalls int
	texts       []string
	refusedTerm string
	held        chan struct{}
	pending     int
}

func startClassifier() *classifierServer {
	fake := &classifierServer{answer: defaultAnswer}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.serve))
	return fake
}

func defaultAnswer(string) string {
	return `{"topics":["go"],"sentiment":"positive","is_job_posting":false,"summary":"e2e","language":"en"}`
}

func (f *classifierServer) serve(writer http.ResponseWriter, request *http.Request) {
	if request.Method == http.MethodGet {
		f.answerHealth(writer)
		return
	}
	text := f.recordCall(request)
	f.waitWhileHeld(request.Context())
	f.answerRequest(writer, text)
}

func (f *classifierServer) waitWhileHeld(ctx context.Context) {
	f.mutex.Lock()
	held := f.held
	if held != nil {
		f.pending++
	}
	f.mutex.Unlock()
	if held == nil {
		return
	}
	select {
	case <-held:
	case <-ctx.Done():
	}
}

func (f *classifierServer) recordCall(request *http.Request) string {
	var body struct {
		Messages []struct {
			Content string `json:"content"`
		} `json:"messages"`
	}
	_ = json.NewDecoder(request.Body).Decode(&body)
	var content struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal([]byte(body.Messages[len(body.Messages)-1].Content), &content)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.calls++
	f.texts = append(f.texts, content.Text)
	return content.Text
}

func (f *classifierServer) answerHealth(writer http.ResponseWriter) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if clock.NewClock().Now().Before(f.failUntil) {
		writer.WriteHeader(http.StatusInternalServerError)
		return
	}
	writer.WriteHeader(http.StatusOK)
}

func (f *classifierServer) answerRequest(writer http.ResponseWriter, text string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if clock.NewClock().Now().Before(f.failUntil) {
		f.failedCalls++
		writer.WriteHeader(http.StatusInternalServerError)
		return
	}
	if f.refusedTerm != "" && strings.Contains(text, f.refusedTerm) {
		f.failedCalls++
		writer.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	encoded, _ := json.Marshal(f.answer(text))
	fmt.Fprintf(writer, `{"choices":[{"message":{"content":%s}}]}`, encoded)
}

func (f *classifierServer) URL() string {
	return f.server.URL + "/v1"
}

func (f *classifierServer) AnswerWith(answer func(text string) string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.answer = answer
}

func (f *classifierServer) FailFor(duration time.Duration) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.failUntil = clock.NewClock().Now().Add(duration)
}

func (f *classifierServer) Hold() func() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	held := make(chan struct{})
	f.held, f.pending = held, 0
	return func() {
		f.mutex.Lock()
		defer f.mutex.Unlock()
		f.held = nil
		close(held)
	}
}

func (f *classifierServer) Pending() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.pending
}

func (f *classifierServer) ForgetCalls() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.texts, f.calls = nil, 0
}

func (f *classifierServer) CallsPerText(term string) map[string]int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	counts := map[string]int{}
	for _, text := range f.texts {
		if strings.Contains(text, term) {
			counts[text]++
		}
	}
	return counts
}

func (f *classifierServer) RefuseTerm(term string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.refusedTerm = term
}

func (f *classifierServer) Calls() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.calls
}

func (f *classifierServer) CallsFor(term string) int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	count := 0
	for _, text := range f.texts {
		if strings.Contains(text, term) {
			count++
		}
	}
	return count
}

type receivedHook struct {
	Header http.Header
	Body   []byte
}

type webhookReceiver struct {
	server   *http.Server
	mutex    sync.Mutex
	requests map[string][]receivedHook
	statuses map[string][]int
}

func startWebhookReceiver(certificates certificateFiles, address string) (*webhookReceiver, error) {
	receiver := &webhookReceiver{requests: map[string][]receivedHook{}, statuses: map[string][]int{}}
	receiver.server = &http.Server{Addr: address, Handler: http.HandlerFunc(receiver.serve), TLSConfig: certificates.serverConfig(), ReadHeaderTimeout: 5 * time.Second}
	listener, err := tls12Listen(address, receiver.server.TLSConfig)
	if err != nil {
		return nil, err
	}
	go func() { _ = receiver.server.Serve(listener) }()
	return receiver, nil
}

func (r *webhookReceiver) serve(writer http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.requests[request.URL.Path] = append(r.requests[request.URL.Path], receivedHook{Header: request.Header.Clone(), Body: body})
	writer.WriteHeader(r.nextStatus(request.URL.Path))
}

func (r *webhookReceiver) nextStatus(path string) int {
	planned := r.statuses[path]
	if len(planned) == 0 {
		return http.StatusNoContent
	}
	if len(planned) > 1 {
		r.statuses[path] = planned[1:]
	}
	return planned[0]
}

func (r *webhookReceiver) RespondWith(path string, statuses ...int) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.statuses[path] = statuses
}

func (r *webhookReceiver) Requests(path string) []receivedHook {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]receivedHook{}, r.requests[path]...)
}

func (r *webhookReceiver) Close() {
	_ = r.server.Shutdown(context.Background())
}
