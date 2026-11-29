package classifier

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

const (
	responseBodyLimit = 1 << 20
	protocolOpenAI    = "openai"
	protocolAnthropic = "anthropic"
)

//go:embed system_prompt.txt
var systemPrompt string

var (
	ErrUnknownProtocol       = errors.New("unknown classifier protocol")
	ErrInvalidClassification = signal.ErrInvalidClassification
)

var classificationSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"topics":         map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
		"sentiment":      map[string]any{"type": "string", "enum": []string{signal.SentimentPositive, signal.SentimentNeutral, signal.SentimentNegative}},
		"is_job_posting": map[string]any{"type": "boolean"},
		"summary":        map[string]any{"type": "string"},
		"language":       map[string]any{"type": "string"},
	},
	"required":             []string{"topics", "sentiment", "is_job_posting", "summary", "language"},
	"additionalProperties": false,
}

type ClassifierSettings struct {
	Protocol string
	URL      string
	Model    string
	APIKey   string
	Client   *http.Client
}

type CallError struct {
	Status     int
	RetryAfter time.Duration
	Cause      error
}

func (e *CallError) Error() string {
	if e.Status == 0 {
		return "calling classifier: " + e.Cause.Error()
	}
	return fmt.Sprintf("classifier answered %d: %v", e.Status, e.Cause)
}

func (e *CallError) Unwrap() error {
	return e.Cause
}

func (e *CallError) IsTransient() bool {
	return e.Status == 0 || e.Status == http.StatusTooManyRequests || e.Status >= http.StatusInternalServerError
}

type classificationOutput struct {
	Topics       []string `json:"topics"`
	Sentiment    string   `json:"sentiment"`
	IsJobPosting bool     `json:"is_job_posting"`
	Summary      string   `json:"summary"`
	Language     string   `json:"language"`
}

type userMessage struct {
	Language string `json:"language"`
	Text     string `json:"text"`
}

func NewClassifier(settings ClassifierSettings) (enrichment.Classifier, error) {
	switch settings.Protocol {
	case protocolOpenAI:
		return OpenAIClient{settings: settings}, nil
	case protocolAnthropic:
		return AnthropicClient{settings: settings}, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrUnknownProtocol, settings.Protocol)
}

type userContent userMessage

func buildUserContent(request enrichment.ClassificationRequest) userContent {
	return userContent{Language: request.Language, Text: request.Text}
}

func (c userContent) MarshalJSON() ([]byte, error) {
	inner, innerError := json.Marshal(userMessage(c))
	quoted, quoteError := json.Marshal(string(inner))
	return quoted, errors.Join(innerError, quoteError)
}

func decodeClassification(raw []byte, classifier string) (enrichment.ClassificationResponse, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var output classificationOutput
	if err := decoder.Decode(&output); err != nil {
		return enrichment.ClassificationResponse{}, fmt.Errorf("%w: %w", ErrInvalidClassification, err)
	}
	classification, err := signal.NewClassification(signal.ClassificationInput(output))
	if err != nil {
		return enrichment.ClassificationResponse{}, err
	}
	return enrichment.ClassificationResponse{
		Topics: classification.Topics(), Sentiment: classification.Sentiment(), IsJobPosting: classification.IsJobPosting(),
		Summary: classification.Summary(), Language: classification.Language(), Classifier: classifier,
	}, nil
}

func (s ClassifierSettings) postJSON(ctx context.Context, path string, headers http.Header, payload any) ([]byte, error) {
	body, encodeError := json.Marshal(payload)
	request, requestError := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+path, bytes.NewReader(body))
	if err := errors.Join(encodeError, requestError); err != nil {
		return nil, fmt.Errorf("building classifier request: %w", err)
	}
	request.Header = headers
	request.Header.Set("Content-Type", "application/json")
	response, err := s.Client.Do(request)
	if err != nil {
		return nil, &CallError{Cause: err}
	}
	retryAfter := parseRetryAfter(response.Header.Get("Retry-After"))
	answer, err := httpclient.ReadBody(response, responseBodyLimit)
	if err != nil {
		return nil, &CallError{Cause: err}
	}
	if response.StatusCode != http.StatusOK {
		return nil, &CallError{Status: response.StatusCode, RetryAfter: retryAfter, Cause: errors.New(http.StatusText(response.StatusCode))}
	}
	return answer, nil
}

func parseRetryAfter(value string) time.Duration {
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds < 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}
