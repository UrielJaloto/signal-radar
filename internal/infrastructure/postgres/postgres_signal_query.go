package postgres

import (
	"strconv"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

const (
	signalColumns         = "tenant_id, watch_ids, fingerprint, source, external_id, url, author_handle, language, text, folded_text, topics, sentiment, is_job_posting, summary, published_at, received_at, classified_at, content_key, attributes, urls, sources, status"
	searchStatementPrefix = "SELECT " + signalColumns + " FROM signals.signal WHERE "
	descendingSuffix      = " ORDER BY published_at DESC, fingerprint DESC LIMIT "
	ascendingSuffix       = " ORDER BY published_at, fingerprint LIMIT "
)

type searchFilter struct {
	fragment   string
	readValues func(query indexing.SearchQuery) []any
}

type conditionBuilder struct {
	conditions []string
	arguments  []any
}

var searchFilters = []searchFilter{
	{fragment: "tenant_id = ?", readValues: func(query indexing.SearchQuery) []any { return []any{query.TenantID} }},
	{fragment: "search @@ to_tsquery('simple', ?)", readValues: readTextQuery},
	{fragment: "?::uuid = ANY (watch_ids)", readValues: func(query indexing.SearchQuery) []any { return readText(query.Filters.WatchID) }},
	{fragment: "source = ?", readValues: func(query indexing.SearchQuery) []any { return readText(query.Filters.Source) }},
	{fragment: "? = ANY (topics)", readValues: func(query indexing.SearchQuery) []any { return readText(query.Filters.Topic) }},
	{fragment: "sentiment = ?", readValues: func(query indexing.SearchQuery) []any { return readText(query.Filters.Sentiment) }},
	{fragment: "is_job_posting", readValues: readJobPostingFilter},
	{fragment: "status = ?", readValues: func(query indexing.SearchQuery) []any { return readText(query.Filters.Status) }},
	{fragment: "published_at >= ?", readValues: func(query indexing.SearchQuery) []any { return readMoment(query.From) }},
	{fragment: "published_at < ?", readValues: func(query indexing.SearchQuery) []any { return readMoment(query.To) }},
	{fragment: "(published_at, fingerprint) < (?, ?)", readValues: readCursorBefore},
	{fragment: "(published_at, fingerprint) > (?, ?)", readValues: readCursorAfter},
}

func buildSearchStatement(query indexing.SearchQuery) (string, []any) {
	builder := conditionBuilder{}
	for _, filter := range searchFilters {
		if values := filter.readValues(query); values != nil {
			builder.appendFilter(filter.fragment, values...)
		}
	}
	builder.arguments = append(builder.arguments, int(query.Limit))
	limit := "$" + strconv.Itoa(len(builder.arguments))
	suffix := descendingSuffix
	if query.IsAscending {
		suffix = ascendingSuffix
	}
	return searchStatementPrefix + strings.Join(builder.conditions, " AND ") + suffix + limit, builder.arguments
}

func (b *conditionBuilder) appendFilter(fragment string, values ...any) {
	for _, value := range values {
		b.arguments = append(b.arguments, value)
		fragment = strings.Replace(fragment, "?", "$"+strconv.Itoa(len(b.arguments)), 1)
	}
	b.conditions = append(b.conditions, fragment)
}

func buildTextQuery(expression watch.Expression) string {
	switch expression.Operator {
	case watch.OperatorTerm:
		return buildTermQuery(expression.Term)
	case watch.OperatorNot:
		return "!" + wrapTextQuery(expression.Children[0])
	case watch.OperatorAny:
		return joinTextQueries(expression.Children, " | ")
	}
	return joinTextQueries(expression.Children, " & ")
}

func joinTextQueries(children []watch.Expression, separator string) string {
	parts := make([]string, 0, len(children))
	for _, child := range children {
		parts = append(parts, wrapTextQuery(child))
	}
	return strings.Join(parts, separator)
}

func wrapTextQuery(expression watch.Expression) string {
	isCompound := expression.Operator == watch.OperatorAny || expression.Operator == watch.OperatorAll
	if isCompound || (expression.Operator == watch.OperatorTerm && expression.Term.IsPhrase()) {
		return "(" + buildTextQuery(expression) + ")"
	}
	return buildTextQuery(expression)
}

func buildTermQuery(term watch.Term) string {
	words := term.Words()
	quoted := make([]string, 0, len(words))
	for _, word := range words {
		spelled := signal.ReplaceSymbols(signal.FoldText(word))
		quoted = append(quoted, "'"+strings.ReplaceAll(spelled, "'", "''")+"'")
	}
	return strings.Join(quoted, " <-> ")
}

func readTextQuery(query indexing.SearchQuery) []any {
	if query.Query.Text() == "" {
		return nil
	}
	return []any{buildTextQuery(query.Query.Expression())}
}

func readJobPostingFilter(query indexing.SearchQuery) []any {
	if !query.Filters.IsJobPostingOnly {
		return nil
	}
	return []any{}
}

func readCursorBefore(query indexing.SearchQuery) []any {
	if query.Cursor.IsZero() || query.IsAscending {
		return nil
	}
	return []any{query.Cursor.PublishedAt(), query.Cursor.ID()}
}

func readCursorAfter(query indexing.SearchQuery) []any {
	if query.Cursor.IsZero() || !query.IsAscending {
		return nil
	}
	return []any{query.Cursor.PublishedAt(), query.Cursor.ID()}
}

func readText(text string) []any {
	if text == "" {
		return nil
	}
	return []any{text}
}

func readMoment(moment time.Time) []any {
	if moment.IsZero() {
		return nil
	}
	return []any{moment}
}
