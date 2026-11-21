package watch

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	ReasonEmptyQuery            = "empty query"
	ReasonUnbalancedParenthesis = "unbalanced parenthesis"
	ReasonUnterminatedPhrase    = "unterminated phrase"
	ReasonTermTooShort          = "term too short"
	ReasonTermTooLong           = "term too long"
	ReasonTooManyTerms          = "too many terms"
	ReasonNestingTooDeep        = "nesting too deep"
	ReasonDanglingOperator      = "dangling operator"
	ReasonOnlyExclusions        = "only exclusions"
	ReasonExclusionInsideOR     = "exclusion inside OR"
	ReasonEmptyGroup            = "empty group"
)

var ErrInvalidQuery = errors.New("invalid query")

type QueryError struct {
	Position int
	Reason   string
}

func (e *QueryError) Error() string {
	return fmt.Sprintf("%v at position %d: %s", ErrInvalidQuery, e.Position, e.Reason)
}

func (e *QueryError) Unwrap() error {
	return ErrInvalidQuery
}

type Query struct {
	text string
	root Expression
}

type Term struct {
	words      []string
	isExcluded bool
}

type Expression interface {
	isExpression()
}

type TermExpression struct {
	Term Term
}

type AllExpression struct {
	Children []Expression
}

type AnyExpression struct {
	Children []Expression
}

type NotExpression struct {
	Child Expression
}

func (TermExpression) isExpression() {}
func (AllExpression) isExpression()  {}
func (AnyExpression) isExpression()  {}
func (NotExpression) isExpression()  {}

func ParseQuery(text string) (Query, error) {
	if strings.TrimSpace(text) == "" {
		return Query{}, &QueryError{Position: 0, Reason: ReasonEmptyQuery}
	}
	root, err := parseExpression([]rune(text))
	if err != nil {
		return Query{}, err
	}
	marked := markExcludedTerms(root, false)
	if len(collectRequiredWords(marked)) == 0 {
		return Query{}, &QueryError{Position: 0, Reason: ReasonOnlyExclusions}
	}
	return Query{text: text, root: marked}, nil
}

func (q Query) Text() string {
	return q.text
}

func (q Query) Expression() Expression {
	return markExcludedTerms(q.root, false)
}

func (q Query) Terms() []Term {
	terms := []Term{}
	collectTerms(q.root, &terms)
	return slices.DeleteFunc(terms, Term.IsExcluded)
}

func (t Term) Words() []string {
	return slices.Clone(t.words)
}

func (t Term) IsPhrase() bool {
	return len(t.words) > 1
}

func (t Term) IsExcluded() bool {
	return t.isExcluded
}

func markExcludedTerms(expression Expression, isExcluded bool) Expression {
	switch node := expression.(type) {
	case TermExpression:
		return TermExpression{Term: Term{words: slices.Clone(node.Term.words), isExcluded: isExcluded}}
	case AllExpression:
		return AllExpression{Children: markExcludedChildren(node.Children, isExcluded)}
	case AnyExpression:
		return AnyExpression{Children: markExcludedChildren(node.Children, isExcluded)}
	case NotExpression:
		return NotExpression{Child: markExcludedTerms(node.Child, !isExcluded)}
	}
	return expression
}

func markExcludedChildren(children []Expression, isExcluded bool) []Expression {
	marked := make([]Expression, len(children))
	for index, child := range children {
		marked[index] = markExcludedTerms(child, isExcluded)
	}
	return marked
}

func collectTerms(expression Expression, terms *[]Term) {
	switch node := expression.(type) {
	case TermExpression:
		*terms = append(*terms, node.Term)
	case AllExpression:
		collectChildTerms(node.Children, terms)
	case AnyExpression:
		collectChildTerms(node.Children, terms)
	case NotExpression:
		collectTerms(node.Child, terms)
	}
}

func collectChildTerms(children []Expression, terms *[]Term) {
	for _, child := range children {
		collectTerms(child, terms)
	}
}

func collectRequiredWords(expression Expression) []string {
	switch node := expression.(type) {
	case TermExpression:
		return requiredTermWords(node.Term)
	case AllExpression:
		return firstRequiredWords(node.Children)
	case AnyExpression:
		return unionRequiredWords(node.Children)
	}
	return nil
}

func requiredTermWords(term Term) []string {
	if term.isExcluded {
		return nil
	}
	return term.words
}

func firstRequiredWords(children []Expression) []string {
	for _, child := range children {
		if words := collectRequiredWords(child); len(words) > 0 {
			return words
		}
	}
	return nil
}

func unionRequiredWords(children []Expression) []string {
	union := []string{}
	for _, child := range children {
		words := collectRequiredWords(child)
		if len(words) == 0 {
			return nil
		}
		union = append(union, words...)
	}
	return union
}
