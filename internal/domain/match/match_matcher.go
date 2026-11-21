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
	expression watch.Expression
}

type wordSequence struct {
	words    []string
	distinct map[string]bool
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
	m.watches = append(m.watches, compiledWatch{watch: candidate, expression: candidate.Query().Expression()})
	for _, word := range positiveWords(candidate.Query()) {
		m.index[word] = append(m.index[word], position)
	}
}

func positiveWords(query watch.Query) []string {
	words := []string{}
	for _, term := range query.Terms() {
		words = append(words, term.Words()...)
	}
	slices.Sort(words)
	return slices.Compact(words)
}

func (m Matcher) WatchCount() int {
	return len(m.watches)
}

func (m Matcher) Match(item signal.Signal) []Match {
	sequence := newWordSequence(watch.ExtractWords(item.Text()))
	watchIDsByTenant := map[string][]string{}
	for _, position := range m.findCandidates(sequence) {
		candidate := m.watches[position]
		if candidate.accepts(item, sequence) {
			tenantID := candidate.watch.TenantID()
			watchIDsByTenant[tenantID] = append(watchIDsByTenant[tenantID], candidate.watch.ID())
		}
	}
	return groupByTenant(watchIDsByTenant, item)
}

func newWordSequence(words []string) wordSequence {
	distinct := make(map[string]bool, len(words))
	for _, word := range words {
		distinct[word] = true
	}
	return wordSequence{words: words, distinct: distinct}
}

func (m Matcher) findCandidates(sequence wordSequence) []int {
	candidates := []int{}
	for word := range sequence.distinct {
		candidates = append(candidates, m.index[word]...)
	}
	slices.Sort(candidates)
	return slices.Compact(candidates)
}

func (c compiledWatch) accepts(item signal.Signal, sequence wordSequence) bool {
	return c.watch.AcceptsSource(item.Source()) && c.watch.AcceptsLanguage(item.Language()) &&
		sequence.satisfies(c.expression)
}

func (s wordSequence) satisfies(expression watch.Expression) bool {
	switch node := expression.(type) {
	case watch.TermExpression:
		return s.containsPhrase(node.Term.Words())
	case watch.AllExpression:
		return s.satisfiesAll(node.Children)
	case watch.AnyExpression:
		return slices.ContainsFunc(node.Children, s.satisfies)
	case watch.NotExpression:
		return !s.satisfies(node.Child)
	}
	return false
}

func (s wordSequence) satisfiesAll(children []watch.Expression) bool {
	for _, child := range children {
		if !s.satisfies(child) {
			return false
		}
	}
	return true
}

func (s wordSequence) containsPhrase(phrase []string) bool {
	if len(phrase) == 1 {
		return s.distinct[phrase[0]]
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
