package classifier

import (
	"errors"
	"net/http"
	"testing"
)

const anthropicToolAnswer = `{"content":[{"type":"text","text":"thinking"},{"type":"tool_use","name":"other","input":{}},{"type":"tool_use","name":"record_classification","input":` + validOutput + `}]}`

func TestAnthropicClient_Classify_RequestShape(t *testing.T) {
	server, captured := startServer(t, reply{status: http.StatusOK, body: anthropicToolAnswer})
	if _, err := newTestClassifier(t, protocolAnthropic, server.URL, "key-1").Classify(t.Context(), sampleRequest); err != nil {
		t.Fatalf("error = %v", err)
	}
	request, body := captured.requests[0], captured.bodies[0]
	if request.URL.Path != "/messages" || request.Header.Get("x-api-key") != "key-1" || request.Header.Get("anthropic-version") != "2023-06-01" {
		t.Fatalf("request = %s %v", request.URL.Path, request.Header)
	}
	choice := body["tool_choice"].(map[string]any)
	tool := body["tools"].([]any)[0].(map[string]any)
	if body["max_tokens"] != 400.0 || body["system"] != systemPrompt || choice["type"] != "tool" || choice["name"] != classificationTool || tool["name"] != classificationTool {
		t.Fatalf("body = %v", body)
	}
}

func TestAnthropicClient_Classify_ReadsToolUse(t *testing.T) {
	server, _ := startServer(t, reply{status: http.StatusOK, body: anthropicToolAnswer})
	response, err := newTestClassifier(t, protocolAnthropic, server.URL, "k").Classify(t.Context(), sampleRequest)
	if err != nil || response.Classifier != "anthropic/m1" || response.Summary != "Go release" {
		t.Fatalf("response = %+v, error = %v", response, err)
	}
}

func TestAnthropicClient_Classify_Errors(t *testing.T) {
	answers := []reply{{status: http.StatusOK, body: `oops`}, {status: http.StatusOK, body: `{"content":[{"type":"text","text":"no"}]}`}}
	for _, answer := range answers {
		server, _ := startServer(t, answer)
		if _, err := newTestClassifier(t, protocolAnthropic, server.URL, "k").Classify(t.Context(), sampleRequest); !errors.Is(err, ErrInvalidClassification) {
			t.Fatalf("%s error = %v", answer.body, err)
		}
	}
	server, _ := startServer(t, reply{status: http.StatusBadGateway})
	_, err := newTestClassifier(t, protocolAnthropic, server.URL, "k").Classify(t.Context(), sampleRequest)
	assertCallError(t, err, true, 0)
}
