package match

import (
	"slices"
	"strings"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

type Matcher struct {
	watches []compiledWatch
	index   map[string][]int
}

type compiledWatch struct {
	watch      watch.Watch
	expression compiledExpression
}

type compiledExpression struct {
	operator string
	phrase   []string
	children []compiledExpression
}

type wordSequence struct {
	words []string
}

func NewMatcher(watches []watch.Watch) Matcher {
	matcher := Matcher{watches: []compiledWatch{}, index: map[string][]int{}}
	for _, candidate := range watches {
		if candidate.IsEnabled() {
			matcher.addWatch(candidate)
		}
	}
	return matcher
}

func (m *Matcher) addWatch(candidate watch.Watch) {
	position := len(m.watches)
	m.watches = append(m.watches, compiledWatch{watch: candidate, expression: compileExpression(candidate.Query().Expression())})
	for _, word := range collectPositiveWords(candidate.Query()) {
		m.index[word] = append(m.index[word], position)
	}
}

func collectPositiveWords(query watch.Query) []string {
	words := []string{}
	for _, term := range query.ListTerms() {
		words = append(words, term.Words()...)
	}
	slices.Sort(words)
	return slices.Compact(words)
}

func (m Matcher) WatchCount() int {
	return len(m.watches)
}

func (m Matcher) Match(item signal.Signal) []Match {
	sequence := wordSequence{words: signal.ExtractWords(item.Text())}
	candidates := m.findCandidates(sequence)
	if len(candidates) == 0 {
		return nil
	}
	watchIDsByTenant := map[string][]string{}
	for _, position := range candidates {
		candidate := m.watches[position]
		if candidate.canMatch(item, sequence) {
			tenantID := candidate.watch.TenantID()
			watchIDsByTenant[tenantID] = append(watchIDsByTenant[tenantID], candidate.watch.ID())
		}
	}
	return groupByTenant(watchIDsByTenant, item)
}

func (m Matcher) findCandidates(sequence wordSequence) []int {
	var candidates []int
	for _, word := range sequence.words {
		candidates = append(candidates, m.index[word]...)
	}
	slices.Sort(candidates)
	return slices.Compact(candidates)
}

func (c compiledWatch) canMatch(item signal.Signal, sequence wordSequence) bool {
	return c.watch.IsSourceWatched(item.Source()) && c.watch.IsLanguageWatched(item.Language()) &&
		sequence.canSatisfy(c.expression)
}

func compileExpression(expression watch.Expression) compiledExpression {
	compiled := compiledExpression{operator: expression.Operator, phrase: expression.Term.Words()}
	for _, child := range expression.Children {
		compiled.children = append(compiled.children, compileExpression(child))
	}
	return compiled
}

func (s wordSequence) canSatisfy(expression compiledExpression) bool {
	switch expression.operator {
	case watch.OperatorTerm:
		return s.containsPhrase(expression.phrase)
	case watch.OperatorAll:
		return s.canSatisfyAll(expression.children)
	case watch.OperatorAny:
		return slices.ContainsFunc(expression.children, s.canSatisfy)
	case watch.OperatorNot:
		return !s.canSatisfy(expression.children[0])
	}
	return false
}

func (s wordSequence) canSatisfyAll(children []compiledExpression) bool {
	for _, child := range children {
		if !s.canSatisfy(child) {
			return false
		}
	}
	return true
}

func (s wordSequence) containsPhrase(phrase []string) bool {
	if len(phrase) == 1 {
		return slices.Contains(s.words, phrase[0])
	}
	for start := 0; start+len(phrase) <= len(s.words); start++ {
		if slices.Equal(s.words[start:start+len(phrase)], phrase) {
			return true
		}
	}
	return false
}

func groupByTenant(watchIDsByTenant map[string][]string, item signal.Signal) []Match {
	matches := make([]Match, 0, len(watchIDsByTenant))
	for tenantID, watchIDs := range watchIDsByTenant {
		slices.Sort(watchIDs)
		matches = append(matches, Match{tenantID: tenantID, watchIDs: watchIDs, signal: item})
	}
	slices.SortFunc(matches, func(first, second Match) int { return strings.Compare(first.tenantID, second.tenantID) })
	return matches
}
