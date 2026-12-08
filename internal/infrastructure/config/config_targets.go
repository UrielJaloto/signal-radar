package config

import (
	"maps"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

const (
	maximumDocumentTargets  = 2000
	maximumIssueRepos       = 100
	maximumThreadSelectors  = 10
	maximumMastodonTags     = 50
	repositoryLabelMark     = "#"
	selectorSeparator       = ":"
	mastodonTagMark         = "#"
	defaultThreadSelectors  = `whoishiring:^Ask HN: Who is hiring\?`
	legacyFeedTargetsFormat = target.FormatRSS
	templateSeparator       = "="
	slugPlaceholder         = "{slug}"
)

var defaultDocumentURLTemplates = map[string]string{
	target.FormatGreenhouse:      "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true",
	target.FormatLever:           "https://api.lever.co/v0/postings/{slug}?mode=json",
	target.FormatAshby:           "https://api.ashbyhq.com/posting-api/job-board/{slug}",
	target.FormatWorkable:        "https://apply.workable.com/api/v1/widget/accounts/{slug}",
	target.FormatSmartRecruiters: "https://api.smartrecruiters.com/v1/companies/{slug}/postings",
	target.FormatRecruitee:       "https://{slug}.recruitee.com/api/offers/",
	target.FormatTeamtailor:      "https://{slug}.teamtailor.com/jobs.rss",
	target.FormatPersonio:        "https://{slug}.jobs.personio.de/xml",
	target.FormatGupy:            "https://{slug}.gupy.io/",
	target.FormatRemotive:        "https://remotive.com/api/remote-jobs?category={slug}",
}

var (
	repositoryPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$`)
	tagPattern        = regexp.MustCompile(`^[\pL\pN_]{1,100}$`)
)

type TargetSettings struct {
	Documents            map[string][]string
	DocumentURLTemplates map[string]string
	DocumentPollInterval time.Duration
	DocumentConcurrency  int
	IssueRepositories    []IssueRepositorySetting
	ThreadSelectors      []ThreadSelectorSetting
	MastodonTags         []MastodonTagSetting
	MastodonPollInterval time.Duration
	Probe                ProbeSettings
}

type ProbeSettings struct {
	Interval             time.Duration
	Rate                 int
	MaximumActiveTargets int
}

type IssueRepositorySetting struct {
	Owner string
	Name  string
	Label string
}

type ThreadSelectorSetting struct {
	Author       string
	TitlePattern *regexp.Regexp
}

type MastodonTagSetting struct {
	Instance string
	Tag      string
}

func readTargetSettings(reader *Reader, legacyFeedURLs []string) TargetSettings {
	return TargetSettings{
		Documents:            readDocumentTargets(reader, legacyFeedURLs),
		DocumentURLTemplates: readDocumentURLTemplates(reader),
		DocumentPollInterval: reader.ReadDuration("RADAR_DOCUMENT_POLL_INTERVAL", DurationRule{Fallback: 15 * time.Minute, Minimum: 5 * time.Second, Maximum: 24 * time.Hour}),
		DocumentConcurrency:  reader.ReadInteger("RADAR_DOCUMENT_CONCURRENCY", IntegerRule{Fallback: 4, Minimum: 1, Maximum: 32}),
		IssueRepositories:    readIssueRepositories(reader),
		ThreadSelectors:      readThreadSelectors(reader),
		MastodonTags:         readMastodonTags(reader),
		MastodonPollInterval: reader.ReadDuration("RADAR_MASTODON_POLL_INTERVAL", DurationRule{Fallback: 2 * time.Minute, Minimum: 30 * time.Second, Maximum: time.Hour}),
		Probe:                readProbeSettings(reader),
	}
}

func readProbeSettings(reader *Reader) ProbeSettings {
	return ProbeSettings{
		Interval:             reader.ReadDuration("RADAR_TARGET_PROBE_INTERVAL", DurationRule{Fallback: 10 * time.Minute, Minimum: 5 * time.Second, Maximum: 24 * time.Hour}),
		Rate:                 reader.ReadInteger("RADAR_TARGET_PROBE_RATE", IntegerRule{Fallback: 20, Minimum: 1, Maximum: 500}),
		MaximumActiveTargets: reader.ReadInteger("RADAR_MAXIMUM_ACTIVE_TARGETS", IntegerRule{Fallback: 500, Minimum: 1, Maximum: maximumDocumentTargets}),
	}
}

func readDocumentTargets(reader *Reader, legacyFeedURLs []string) map[string][]string {
	const name = "RADAR_DOCUMENT_TARGETS"
	documents := map[string][]string{}
	for _, entry := range reader.ReadStringList(name, "", maximumDocumentTargets) {
		format, reference, isSeparated := strings.Cut(entry, selectorSeparator)
		if !isSeparated || target.ValidateReference(format, reference) != nil {
			reader.addProblem(name, "invalid target "+entry)
			continue
		}
		documents[format] = append(documents[format], reference)
	}
	documents[legacyFeedTargetsFormat] = append(documents[legacyFeedTargetsFormat], legacyFeedURLs...)
	return documents
}

func readIssueRepositories(reader *Reader) []IssueRepositorySetting {
	const name = "RADAR_ISSUE_REPOSITORIES"
	repositories := []IssueRepositorySetting{}
	for _, entry := range reader.ReadStringList(name, "", maximumIssueRepos) {
		path, label, _ := strings.Cut(entry, repositoryLabelMark)
		if !repositoryPattern.MatchString(path) {
			reader.addProblem(name, "invalid repository "+entry)
			continue
		}
		owner, repository, _ := strings.Cut(path, "/")
		repositories = append(repositories, IssueRepositorySetting{Owner: owner, Name: repository, Label: label})
	}
	return repositories
}

func readThreadSelectors(reader *Reader) []ThreadSelectorSetting {
	const name = "RADAR_THREAD_SELECTORS"
	selectors := []ThreadSelectorSetting{}
	for _, entry := range reader.ReadStringList(name, defaultThreadSelectors, maximumThreadSelectors) {
		author, pattern, isSeparated := strings.Cut(entry, selectorSeparator)
		compiled, err := regexp.Compile(pattern)
		if !isSeparated || author == "" || err != nil {
			reader.addProblem(name, "invalid selector "+entry)
			continue
		}
		selectors = append(selectors, ThreadSelectorSetting{Author: author, TitlePattern: compiled})
	}
	return selectors
}

func readMastodonTags(reader *Reader) []MastodonTagSetting {
	const name = "RADAR_MASTODON_TAGS"
	tags := []MastodonTagSetting{}
	for _, entry := range reader.ReadStringList(name, "", maximumMastodonTags) {
		instance, tag, isSeparated := strings.Cut(entry, mastodonTagMark)
		if !isSeparated || !isInstanceHost(instance) || !tagPattern.MatchString(tag) {
			reader.addProblem(name, "invalid tag "+entry)
			continue
		}
		tags = append(tags, MastodonTagSetting{Instance: strings.ToLower(instance), Tag: tag})
	}
	return tags
}

func isInstanceHost(instance string) bool {
	if instance == "" || strings.ContainsAny(instance, "/:@?") || net.ParseIP(instance) != nil {
		return false
	}
	return strings.Contains(instance, ".")
}

func readDocumentURLTemplates(reader *Reader) map[string]string {
	const name = "RADAR_DOCUMENT_URL_TEMPLATES"
	templates := maps.Clone(defaultDocumentURLTemplates)
	for _, entry := range reader.ReadStringList(name, "", len(defaultDocumentURLTemplates)) {
		format, template, isSeparated := strings.Cut(entry, templateSeparator)
		if !isSeparated || !target.IsSlugFormat(format) || !isDocumentURLTemplate(template) {
			reader.addProblem(name, "invalid template "+entry)
			continue
		}
		templates[format] = template
	}
	return templates
}

func isDocumentURLTemplate(template string) bool {
	parsed, err := url.Parse(strings.ReplaceAll(template, slugPlaceholder, "slug"))
	return err == nil && parsed.Scheme == "https" && parsed.Host != "" && strings.Contains(template, slugPlaceholder)
}
