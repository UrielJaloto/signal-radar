package classifier

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

const (
	anthropicVersion       = "2023-06-01"
	anthropicMaximumTokens = 400
	classificationTool     = "record_classification"
)

type AnthropicClient struct {
	settings ClassifierSettings
}

type anthropicTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"input_schema"`
}

type anthropicRequest struct {
	Model         string            `json:"model"`
	MaximumTokens int               `json:"max_tokens"`
	System        string            `json:"system"`
	Messages      []openAIMessage   `json:"messages"`
	Tools         []anthropicTool   `json:"tools"`
	ToolChoice    map[string]string `json:"tool_choice"`
}

type anthropicResponse struct {
	Content []struct {
		Type  string          `json:"type"`
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	} `json:"content"`
}

func (c AnthropicClient) Classify(ctx context.Context, request enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
	payload := anthropicRequest{
		Model: c.settings.Model, MaximumTokens: anthropicMaximumTokens, System: systemPrompt,
		Messages:   []openAIMessage{{Role: "user", Content: buildUserContent(request)}},
		Tools:      []anthropicTool{{Name: classificationTool, Description: "Record the classification of the post.", InputSchema: classificationSchema}},
		ToolChoice: map[string]string{"type": "tool", "name": classificationTool},
	}
	answer, err := c.settings.postJSON(ctx, "/messages", c.buildHeaders(), payload)
	if err != nil {
		return enrichment.ClassificationResponse{}, err
	}
	var decoded anthropicResponse
	if err := json.Unmarshal(answer, &decoded); err != nil {
		return enrichment.ClassificationResponse{}, fmt.Errorf("%w: %w", ErrInvalidClassification, err)
	}
	for _, block := range decoded.Content {
		if block.Type == "tool_use" && block.Name == classificationTool {
			return decodeClassification(block.Input, protocolAnthropic+"/"+c.settings.Model)
		}
	}
	return enrichment.ClassificationResponse{}, fmt.Errorf("%w: no tool call in the response", ErrInvalidClassification)
}

func (c AnthropicClient) CheckHealth(ctx context.Context) error {
	return c.settings.probe(ctx, "/models", c.buildHeaders())
}

func (c AnthropicClient) buildHeaders() http.Header {
	headers := http.Header{}
	headers.Set("x-api-key", c.settings.APIKey)
	headers.Set("anthropic-version", anthropicVersion)
	return headers
}
