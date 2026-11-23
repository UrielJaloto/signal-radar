package alert

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

var (
	createdAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	changedAt = createdAt.Add(time.Hour)
)

func validRuleInput() RuleInput {
	return RuleInput{
		ID: "r1", TenantID: "t1", WatchID: "w1", Kind: KindMatch, Destination: "https://hooks.example.com/x",
		Filters: Filters{IsJobPostingOnly: true, Sentiment: signal.SentimentPositive, Topic: " Go "},
		Secret:  strings.Repeat("aZ0-_", 8) + "abc", IsEnabled: true, CreatedAt: createdAt,
	}
}

func TestNewRule_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *RuleInput)
		err    error
	}{
		{name: "valid match rule", change: func(*RuleInput) {}},
		{name: "valid spike rule", change: func(input *RuleInput) { input.Kind = KindSpike; input.Filters = Filters{} }},
		{name: "unknown kind", change: func(input *RuleInput) { input.Kind = "digest" }, err: ErrInvalidKind},
		{name: "empty watch", change: func(input *RuleInput) { input.WatchID = "" }, err: ErrInvalidRule},
		{name: "42-character secret", change: func(input *RuleInput) { input.Secret = input.Secret[:42] }, err: ErrInvalidRule},
		{name: "unknown sentiment", change: func(input *RuleInput) { input.Filters.Sentiment = "angry" }, err: ErrInvalidFilter},
		{name: "short topic", change: func(input *RuleInput) { input.Filters.Topic = "a" }, err: ErrInvalidFilter},
		{name: "spike with filter", change: func(input *RuleInput) { input.Kind = KindSpike }, err: ErrInvalidFilter},
		{name: "blocked destination", change: func(input *RuleInput) { input.Destination = "http://h.com" }, err: ErrBlockedDestination},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validRuleInput()
			testCase.change(&input)
			if _, err := NewRule(input); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func newValidRule(t *testing.T) Rule {
	t.Helper()
	rule, err := NewRule(validRuleInput())
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

func TestNewRule_KeepsFields(t *testing.T) {
	rule := newValidRule(t)
	input := validRuleInput()
	if rule.ID() != "r1" || rule.TenantID() != "t1" || rule.WatchID() != "w1" || rule.Kind() != KindMatch {
		t.Fatalf("rule = %+v", rule)
	}
	if rule.Destination().String() != input.Destination || rule.Secret() != input.Secret || rule.Filters().Topic != "go" {
		t.Fatalf("rule = %+v", rule)
	}
	if !rule.IsEnabled() || !rule.CreatedAt().Equal(createdAt) || !rule.UpdatedAt().Equal(createdAt) {
		t.Fatalf("rule = %+v", rule)
	}
}

func TestRestoreRule_KeepsUpdatedAt(t *testing.T) {
	rule, err := RestoreRule(RuleSnapshot{RuleInput: validRuleInput(), UpdatedAt: changedAt})
	if err != nil || !rule.UpdatedAt().Equal(changedAt) {
		t.Fatalf("rule = %+v, error = %v", rule, err)
	}
}

func TestRule_DisableAndEnable(t *testing.T) {
	rule := newValidRule(t)
	rule.Disable(changedAt)
	if rule.IsEnabled() || !rule.UpdatedAt().Equal(changedAt) {
		t.Fatalf("rule = %+v", rule)
	}
	rule.Enable(changedAt.Add(time.Minute))
	if !rule.IsEnabled() || !rule.UpdatedAt().Equal(changedAt.Add(time.Minute)) {
		t.Fatalf("rule = %+v", rule)
	}
}

func TestRule_ChangeDestination_Cases(t *testing.T) {
	rule := newValidRule(t)
	if err := rule.ChangeDestination("https://other.example.com/y", changedAt); err != nil || rule.Destination().Host() != "other.example.com" {
		t.Fatalf("rule = %+v, error = %v", rule, err)
	}
	err := rule.ChangeDestination("https://10.0.0.1/", changedAt.Add(time.Minute))
	if !errors.Is(err, ErrBlockedDestination) || rule.Destination().Host() != "other.example.com" || !rule.UpdatedAt().Equal(changedAt) {
		t.Fatalf("rule = %+v, error = %v", rule, err)
	}
}

func buildClassification(t *testing.T, isJobPosting bool, sentiment string, topics ...string) signal.Classification {
	t.Helper()
	classification, err := signal.NewClassification(signal.ClassificationInput{
		Topics: topics, Sentiment: sentiment, IsJobPosting: isJobPosting, Summary: "summary", Language: "en",
	})
	if err != nil {
		t.Fatal(err)
	}
	return classification
}

func TestRule_AcceptsClassification_Cases(t *testing.T) {
	ruleWith := func(filters Filters) Rule {
		input := validRuleInput()
		input.Filters = filters
		rule, err := NewRule(input)
		if err != nil {
			t.Fatal(err)
		}
		return rule
	}
	job := buildClassification(t, true, signal.SentimentPositive, "go")
	notJob := buildClassification(t, false, signal.SentimentNegative, "rust")
	cases := []struct {
		name           string
		rule           Rule
		classification signal.Classification
		want           bool
	}{
		{name: "job only, job", rule: ruleWith(Filters{IsJobPostingOnly: true}), classification: job, want: true},
		{name: "job only, not job", rule: ruleWith(Filters{IsJobPostingOnly: true}), classification: notJob, want: false},
		{name: "sentiment matches", rule: ruleWith(Filters{Sentiment: signal.SentimentPositive}), classification: job, want: true},
		{name: "sentiment differs", rule: ruleWith(Filters{Sentiment: signal.SentimentPositive}), classification: notJob, want: false},
		{name: "topic matches", rule: ruleWith(Filters{Topic: "Rust"}), classification: notJob, want: true},
		{name: "topic differs", rule: ruleWith(Filters{Topic: "rust"}), classification: job, want: false},
		{name: "no filter", rule: ruleWith(Filters{}), classification: notJob, want: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testCase.rule.CanDeliver(testCase.classification); got != testCase.want {
				t.Fatalf("CanDeliver = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestRule_ChangeFilters_Cases(t *testing.T) {
	rule := newValidRule(t)
	if err := rule.ChangeFilters(Filters{Topic: " Rust "}, changedAt); err != nil || rule.Filters().Topic != "rust" || !rule.UpdatedAt().Equal(changedAt) {
		t.Fatalf("rule = %+v, error = %v", rule, err)
	}
	if err := rule.ChangeFilters(Filters{Sentiment: "angry"}, changedAt.Add(time.Minute)); !errors.Is(err, ErrInvalidFilter) || rule.Filters().Topic != "rust" {
		t.Fatalf("rule = %+v, error = %v", rule, err)
	}
}
