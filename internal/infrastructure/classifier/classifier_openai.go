package classifier

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

type OpenAIClient struct {
	settings ClassifierSettings
}

type openAIMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type openAIRequest struct {
	Model          string          `json:"model"`
	Temperature    float64         `json:"temperature"`
	Messages       []openAIMessage `json:"messages"`
	ResponseFormat map[string]any  `json:"response_format"`
}

type openAIResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

func (c OpenAIClient) Classify(ctx context.Context, request enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
	payload := openAIRequest{
		Model: c.settings.Model,
		Messages: []openAIMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: buildUserContent(request)},
		},
		ResponseFormat: map[string]any{
			"type":        "json_schema",
			"json_schema": map[string]any{"name": "classification", "strict": true, "schema": classificationSchema},
		},
	}
	answer, err := c.settings.postJSON(ctx, "/chat/completions", c.buildHeaders(), payload)
	if err != nil {
		return enrichment.ClassificationResponse{}, err
	}
	var decoded openAIResponse
	if err := json.Unmarshal(answer, &decoded); err != nil || len(decoded.Choices) == 0 {
		return enrichment.ClassificationResponse{}, fmt.Errorf("%w: no choice in the response", ErrInvalidClassification)
	}
	return decodeClassification([]byte(decoded.Choices[0].Message.Content), protocolOpenAI+"/"+c.settings.Model)
}

func (c OpenAIClient) CheckHealth(ctx context.Context) error {
	return c.settings.probe(ctx, "/models", c.buildHeaders())
}

func (c OpenAIClient) buildHeaders() http.Header {
	headers := http.Header{}
	if c.settings.APIKey != "" {
		headers.Set("Authorization", "Bearer "+c.settings.APIKey)
	}
	return headers
}
