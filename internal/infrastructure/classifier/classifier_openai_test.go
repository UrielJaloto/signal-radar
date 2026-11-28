package classifier

import (
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestOpenAIClient_Classify_RequestShape(t *testing.T) {
	server, captured := startServer(t, reply{status: http.StatusOK, body: openAIBody(validOutput)})
	if _, err := newTestClassifier(t, protocolOpenAI, server.URL, "").Classify(t.Context(), sampleRequest); err != nil {
		t.Fatalf("error = %v", err)
	}
	request, body := captured.requests[0], captured.bodies[0]
	if request.URL.Path != "/chat/completions" || request.Header.Get("Authorization") != "" {
		t.Fatalf("path %q, authorization %q", request.URL.Path, request.Header.Get("Authorization"))
	}
	if body["model"] != "m1" || body["temperature"] != 0.0 {
		t.Fatalf("body = %v", body)
	}
	messages := body["messages"].([]any)
	system, user := messages[0].(map[string]any), messages[1].(map[string]any)
	if system["role"] != "system" || system["content"] != systemPrompt || user["role"] != "user" {
		t.Fatalf("messages = %v", messages)
	}
	var content map[string]any
	if err := json.Unmarshal([]byte(user["content"].(string)), &content); err != nil || !reflect.DeepEqual(content, map[string]any{"language": "en", "text": "Go 1.27 is out"}) {
		t.Fatalf("user content = %v, error = %v", user["content"], err)
	}
	format := body["response_format"].(map[string]any)
	schema := format["json_schema"].(map[string]any)
	if format["type"] != "json_schema" || schema["strict"] != true || schema["schema"].(map[string]any)["additionalProperties"] != false {
		t.Fatalf("response_format = %v", format)
	}
}

func TestOpenAIClient_Classify_BearerWithKey(t *testing.T) {
	server, captured := startServer(t, reply{status: http.StatusOK, body: openAIBody(validOutput)})
	_, _ = newTestClassifier(t, protocolOpenAI, server.URL, "sk-example").Classify(t.Context(), sampleRequest)
	if header := captured.requests[0].Header.Get("Authorization"); header != "Bearer sk-example" {
		t.Fatalf("authorization = %q", header)
	}
}

func TestOpenAIClient_Classify_Cases(t *testing.T) {
	response := classifyWith(t, reply{status: http.StatusOK, body: openAIBody(validOutput)})
	if response.err != nil || response.Classifier != "openai/m1" || response.Sentiment != "positive" || response.Topics[0] != "go" {
		t.Fatalf("valid = %+v", response)
	}
	invalid := []reply{
		{status: http.StatusOK, body: openAIBody("not json")},
		{status: http.StatusOK, body: openAIBody(`{"topics":["go"],"sentiment":"angry","is_job_posting":false,"summary":"s","language":"en"}`)},
		{status: http.StatusOK, body: `{"choices":[]}`},
		{status: http.StatusOK, body: `oops`},
	}
	for _, answer := range invalid {
		if got := classifyWith(t, answer); !errors.Is(got.err, ErrInvalidClassification) {
			t.Fatalf("%s error = %v", answer.body, got.err)
		}
	}
	assertCallError(t, classifyWith(t, reply{status: 429, retryAfter: "3"}).err, true, 3*time.Second)
	assertCallError(t, classifyWith(t, reply{status: 500}).err, true, 0)
	assertCallError(t, classifyWith(t, reply{status: 400}).err, false, 0)
}

type classified struct {
	Classifier string
	Sentiment  string
	Topics     []string
	err        error
}

func classifyWith(t *testing.T, answer reply) classified {
	t.Helper()
	server, _ := startServer(t, answer)
	response, err := newTestClassifier(t, protocolOpenAI, server.URL, "").Classify(t.Context(), sampleRequest)
	return classified{Classifier: response.Classifier, Sentiment: response.Sentiment, Topics: response.Topics, err: err}
}

func assertCallError(t *testing.T, err error, transient bool, retryAfter time.Duration) {
	t.Helper()
	var failed *CallError
	if !errors.As(err, &failed) || failed.IsTransient() != transient || failed.RetryAfter != retryAfter {
		t.Fatalf("error = %v, want transient %v retry after %s", err, transient, retryAfter)
	}
}
