package signal

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	SentimentPositive = "positive"
	SentimentNeutral  = "neutral"
	SentimentNegative = "negative"
)

const (
	minimumTopics        = 1
	maximumTopics        = 5
	minimumTopicLength   = 2
	maximumTopicLength   = 40
	maximumSummaryLength = 280
)

var (
	ErrInvalidClassification = errors.New("invalid classification")
	ErrInvalidSentiment      = errors.New("invalid sentiment")
)

var knownSentiments = []string{SentimentPositive, SentimentNeutral, SentimentNegative}

type Classification struct {
	topics       []string
	sentiment    string
	isJobPosting bool
	summary      string
	language     string
}

type ClassificationInput struct {
	Topics       []string
	Sentiment    string
	IsJobPosting bool
	Summary      string
	Language     string
}

func NewClassification(input ClassificationInput) (Classification, error) {
	topics, isValid := normalizeTopics(input.Topics)
	if !isValid {
		return Classification{}, wrapInvalidField("topics")
	}
	if ValidateSentiment(input.Sentiment) != nil {
		return Classification{}, wrapInvalidField("sentiment")
	}
	summary := strings.TrimSpace(input.Summary)
	if !isRuneCountBetween(summary, 1, maximumSummaryLength) {
		return Classification{}, wrapInvalidField("summary")
	}
	if !isLanguageCode(input.Language) {
		return Classification{}, wrapInvalidField("language")
	}
	return Classification{
		topics: topics, sentiment: input.Sentiment, isJobPosting: input.IsJobPosting,
		summary: summary, language: input.Language,
	}, nil
}

func normalizeTopics(topics []string) ([]string, bool) {
	if len(topics) < minimumTopics || len(topics) > maximumTopics {
		return nil, false
	}
	normalized := []string{}
	for _, topic := range topics {
		cleaned := strings.ToLower(strings.TrimSpace(topic))
		if !isRuneCountBetween(cleaned, minimumTopicLength, maximumTopicLength) {
			return nil, false
		}
		if !slices.Contains(normalized, cleaned) {
			normalized = append(normalized, cleaned)
		}
	}
	return normalized, true
}

func wrapInvalidField(field string) error {
	return fmt.Errorf("%w: %s", ErrInvalidClassification, field)
}

func isRuneCountBetween(text string, minimum, maximum int) bool {
	length := utf8.RuneCountInString(text)
	return length >= minimum && length <= maximum
}

func (c Classification) Topics() []string {
	return slices.Clone(c.topics)
}

func (c Classification) Sentiment() string {
	return c.sentiment
}

func (c Classification) IsJobPosting() bool {
	return c.isJobPosting
}

func (c Classification) Summary() string {
	return c.summary
}

func (c Classification) Language() string {
	return c.language
}

func ValidateSentiment(sentiment string) error {
	if !slices.Contains(knownSentiments, sentiment) {
		return ErrInvalidSentiment
	}
	return nil
}
