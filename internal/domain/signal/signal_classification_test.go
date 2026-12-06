package signal

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func validClassificationInput() ClassificationInput {
	return ClassificationInput{
		Topics: []string{"go", "jobs"}, Sentiment: SentimentPositive, IsJobPosting: true,
		Summary: " A remote Go job. ", Language: "en",
	}
}

func TestNewClassification_Cases(t *testing.T) {
	cases := []struct {
		name    string
		change  func(input *ClassificationInput)
		message string
	}{
		{name: "valid", change: func(*ClassificationInput) {}},
		{name: "no topic", change: func(input *ClassificationInput) { input.Topics = []string{} }, message: "invalid classification: topics"},
		{name: "6 topics", change: func(input *ClassificationInput) { input.Topics = []string{"aa", "bb", "cc", "dd", "ee", "ff"} }, message: "invalid classification: topics"},
		{name: "short topic", change: func(input *ClassificationInput) { input.Topics = []string{"a"} }, message: "invalid classification: topics"},
		{name: "unknown sentiment", change: func(input *ClassificationInput) { input.Sentiment = "angry" }, message: "invalid classification: sentiment"},
		{name: "281-rune summary", change: func(input *ClassificationInput) { input.Summary = strings.Repeat("é", 281) }, message: "invalid classification: summary"},
		{name: "three-letter language", change: func(input *ClassificationInput) { input.Language = "por" }, message: "invalid classification: language"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validClassificationInput()
			testCase.change(&input)
			_, err := NewClassification(input)
			if testCase.message == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidClassification) || err.Error() != testCase.message {
				t.Fatalf("error = %v, want %q", err, testCase.message)
			}
		})
	}
}

func TestNewClassification_NormalizesFields(t *testing.T) {
	input := validClassificationInput()
	input.Topics = []string{"Go", "go", "Rust"}
	classification, err := NewClassification(input)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(classification.Topics(), []string{"go", "rust"}) {
		t.Fatalf("topics = %v", classification.Topics())
	}
	if classification.Sentiment() != SentimentPositive || !classification.IsJobPosting() ||
		classification.Summary() != "A remote Go job." || classification.Language() != "en" {
		t.Fatalf("classification = %+v", classification)
	}
}

func TestValidateSentiment_Cases(t *testing.T) {
	cases := []struct {
		name      string
		sentiment string
		wantErr   error
	}{
		{name: "positive", sentiment: SentimentPositive},
		{name: "neutral", sentiment: SentimentNeutral},
		{name: "negative", sentiment: SentimentNegative},
		{name: "empty", sentiment: "", wantErr: ErrInvalidSentiment},
		{name: "case sensitive", sentiment: "Positive", wantErr: ErrInvalidSentiment},
		{name: "unknown", sentiment: "angry", wantErr: ErrInvalidSentiment},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := ValidateSentiment(testCase.sentiment); !errors.Is(err, testCase.wantErr) {
				t.Fatalf("ValidateSentiment(%q) = %v, want %v", testCase.sentiment, err, testCase.wantErr)
			}
		})
	}
}
