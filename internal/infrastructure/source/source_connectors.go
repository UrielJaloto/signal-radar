package source

import (
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type ConnectorSet struct {
	Connectors []ingestion.Connector
	Documents  []*DocumentConnector
}

type ConnectorDependencies struct {
	Polling       PollingDependencies
	GuardedClient *http.Client
	Backoff       resilience.BackoffSettings
	Seen          SeenStore
	History       DocumentHistory
}

func NewConnectorSet(sources config.SourceSettings, targets config.TargetSettings, dependencies ConnectorDependencies) ConnectorSet {
	documents := NewDocumentConnectors(DocumentSettings{
		PollInterval: targets.DocumentPollInterval, FeedPollInterval: sources.FeedPollInterval,
		Concurrency: targets.DocumentConcurrency, Seeds: targets.Documents, URLTemplates: targets.DocumentURLTemplates,
	}, dependencies.Polling, dependencies.Seen, dependencies.History)
	connectors := buildStreamConnectors(sources, targets, dependencies)
	for _, document := range documents {
		connectors = append(connectors, document)
	}
	return ConnectorSet{Connectors: connectors, Documents: documents}
}

func buildStreamConnectors(sources config.SourceSettings, targets config.TargetSettings, dependencies ConnectorDependencies) []ingestion.Connector {
	polling := dependencies.Polling
	guarded := polling
	guarded.Client = dependencies.GuardedClient
	return []ingestion.Connector{
		NewJetstreamConnector(JetstreamSettings{URLs: sources.JetstreamURLs, IdleTimeout: sources.JetstreamIdleTimeout}, polling.Clock, dependencies.Backoff, polling.Drops, polling.Logger),
		NewHackerNewsConnector(HackerNewsSettings{BaseURL: sources.HackerNewsBaseURL, PollInterval: sources.HackerNewsPollInterval}, polling),
		NewGitHubConnector(GitHubSettings{BaseURL: sources.GitHubBaseURL, PollInterval: sources.GitHubPollInterval, Token: sources.GitHubToken}, polling),
		NewIssueConnector(IssueSettings{
			BaseURL: sources.GitHubBaseURL, PollInterval: sources.GitHubPollInterval, Token: sources.GitHubToken, Repositories: toIssueRepositories(targets.IssueRepositories),
		}, polling),
		NewHackerNewsThreadConnector(ThreadSettings{
			BaseURL: sources.HackerNewsBaseURL, PollInterval: sources.HackerNewsPollInterval, Selectors: toThreadSelectors(targets.ThreadSelectors),
		}, polling, dependencies.Seen),
		NewMastodonConnector(MastodonSettings{PollInterval: targets.MastodonPollInterval, Tags: toMastodonTags(targets.MastodonTags)}, guarded),
	}
}

func toIssueRepositories(settings []config.IssueRepositorySetting) []IssueRepository {
	repositories := make([]IssueRepository, 0, len(settings))
	for _, setting := range settings {
		repositories = append(repositories, IssueRepository(setting))
	}
	return repositories
}

func toThreadSelectors(settings []config.ThreadSelectorSetting) []ThreadSelector {
	selectors := make([]ThreadSelector, 0, len(settings))
	for _, setting := range settings {
		selectors = append(selectors, ThreadSelector(setting))
	}
	return selectors
}

func toMastodonTags(settings []config.MastodonTagSetting) []MastodonTag {
	tags := make([]MastodonTag, 0, len(settings))
	for _, setting := range settings {
		tags = append(tags, MastodonTag(setting))
	}
	return tags
}
