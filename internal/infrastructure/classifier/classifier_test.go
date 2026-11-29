package classifier

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

const validOutput = `{"topics":["go"],"sentiment":"positive","is_job_posting":false,"summary":"Go release","language":"en"}`

var sampleRequest = enrichment.ClassificationRequest{Language: "en", Text: "Go 1.27 is out"}

type capture struct {
	mutex    sync.Mutex
	requests []*http.Request
	bodies   []map[string]any
}

func (c *capture) record(request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	var decoded map[string]any
	_ = json.Unmarshal(body, &decoded)
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.requests = append(c.requests, request)
	c.bodies = append(c.bodies, decoded)
}

func (c *capture) count() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.requests)
}

type reply struct {
	status     int
	body       string
	retryAfter string
}

func startServer(t *testing.T, replies ...reply) (*httptest.Server, *capture) {
	t.Helper()
	captured := &capture{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		captured.record(request)
		answer := replies[min(captured.count(), len(replies))-1]
		if answer.retryAfter != "" {
			writer.Header().Set("Retry-After", answer.retryAfter)
		}
		writer.WriteHeader(answer.status)
		fmt.Fprint(writer, answer.body)
	}))
	t.Cleanup(server.Close)
	return server, captured
}

func openAIBody(content string) string {
	encoded, _ := json.Marshal(content)
	return `{"choices":[{"message":{"content":` + string(encoded) + `}}]}`
}

func newTestClassifier(t *testing.T, protocol, address, key string) enrichment.Classifier {
	t.Helper()
	classifier, err := NewClassifier(ClassifierSettings{Protocol: protocol, URL: address, Model: "m1", APIKey: key, Client: http.DefaultClient})
	if err != nil {
		t.Fatalf("NewClassifier error = %v", err)
	}
	return classifier
}

func TestNewClassifier_UnknownProtocol(t *testing.T) {
	if _, err := NewClassifier(ClassifierSettings{Protocol: "gemini"}); !errors.Is(err, ErrUnknownProtocol) {
		t.Fatalf("error = %v", err)
	}
}

func TestCallError_Messages(t *testing.T) {
	cause := errors.New("refused")
	cases := []struct {
		failure   *CallError
		message   string
		transient bool
	}{
		{&CallError{Cause: cause}, "calling classifier: refused", true},
		{&CallError{Status: 429, Cause: cause}, "classifier answered 429: refused", true},
		{&CallError{Status: 503, Cause: cause}, "classifier answered 503: refused", true},
		{&CallError{Status: 400, Cause: cause}, "classifier answered 400: refused", false},
	}
	for _, testCase := range cases {
		if testCase.failure.Error() != testCase.message || testCase.failure.IsTransient() != testCase.transient || !errors.Is(testCase.failure, cause) {
			t.Fatalf("%+v: message %q transient %v", testCase.failure, testCase.failure.Error(), testCase.failure.IsTransient())
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	cases := map[string]time.Duration{"3": 3 * time.Second, "": 0, "-1": 0, "Wed, 21 Oct 2026 07:28:00 GMT": 0}
	for value, want := range cases {
		if got := parseRetryAfter(value); got != want {
			t.Fatalf("parseRetryAfter(%q) = %s, want %s", value, got, want)
		}
	}
}

func TestPostJSON_Errors(t *testing.T) {
	if _, err := (ClassifierSettings{URL: "://bad", Client: http.DefaultClient}).postJSON(t.Context(), "", http.Header{}, struct{}{}); err == nil {
		t.Fatal("bad address succeeded")
	}
	var failed *CallError
	if _, err := (ClassifierSettings{URL: "http://127.0.0.1:1", Client: http.DefaultClient}).postJSON(t.Context(), "", http.Header{}, struct{}{}); !errors.As(err, &failed) || !failed.IsTransient() {
		t.Fatalf("refused connection error = %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Length", "100")
		fmt.Fprint(writer, "short")
	}))
	defer server.Close()
	if _, err := (ClassifierSettings{URL: server.URL, Client: http.DefaultClient}).postJSON(t.Context(), "", http.Header{}, struct{}{}); !errors.As(err, &failed) || failed.Status != 0 {
		t.Fatalf("truncated body error = %v", err)
	}
}

func TestDecodeClassification_Errors(t *testing.T) {
	cases := []string{`not json`, `{"topics":["go"],"extra":1}`, `{"topics":["go"],"sentiment":"angry","summary":"s","language":"en"}`}
	for _, raw := range cases {
		if _, err := decodeClassification([]byte(raw), "x"); !errors.Is(err, ErrInvalidClassification) {
			t.Fatalf("decode(%s) error = %v", raw, err)
		}
	}
}
