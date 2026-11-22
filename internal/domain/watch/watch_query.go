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

const (
	OperatorTerm = "term"
	OperatorAll  = "all"
	OperatorAny  = "any"
	OperatorNot  = "not"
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

type Expression struct {
	Operator string
	Term     Term
	Children []Expression
}

func ParseQuery(text string) (Query, error) {
	if strings.TrimSpace(text) == "" {
		return Query{}, &QueryError{Position: 0, Reason: ReasonEmptyQuery}
	}
	root, err := parseExpression([]rune(text))
	if err != nil {
		return Query{}, err
	}
	marked := root.markExcludedTerms(0)
	if len(marked.collectRequiredWords()) == 0 {
		return Query{}, &QueryError{Position: 0, Reason: ReasonOnlyExclusions}
	}
	return Query{text: text, root: marked}, nil
}

func (q Query) Text() string {
	return q.text
}

func (q Query) Expression() Expression {
	return q.root.markExcludedTerms(0)
}

func (q Query) ListTerms() []Term {
	terms := []Term{}
	q.root.collectTerms(&terms)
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

func (e Expression) markExcludedTerms(negations int) Expression {
	if e.Operator == OperatorNot {
		negations++
	}
	marked := Expression{Operator: e.Operator}
	if e.Operator == OperatorTerm {
		marked.Term = Term{words: slices.Clone(e.Term.words), isExcluded: negations%2 == 1}
	}
	for _, child := range e.Children {
		marked.Children = append(marked.Children, child.markExcludedTerms(negations))
	}
	return marked
}

func (e Expression) collectTerms(terms *[]Term) {
	if e.Operator == OperatorTerm {
		*terms = append(*terms, e.Term)
	}
	for _, child := range e.Children {
		child.collectTerms(terms)
	}
}

func (e Expression) collectRequiredWords() []string {
	switch e.Operator {
	case OperatorTerm:
		return e.Term.words
	case OperatorAll:
		return findFirstRequiredWords(e.Children)
	case OperatorAny:
		return mergeRequiredWords(e.Children)
	}
	return nil
}

func findFirstRequiredWords(children []Expression) []string {
	for _, child := range children {
		if words := child.collectRequiredWords(); len(words) > 0 {
			return words
		}
	}
	return nil
}

func mergeRequiredWords(children []Expression) []string {
	union := []string{}
	for _, child := range children {
		words := child.collectRequiredWords()
		if len(words) == 0 {
			return nil
		}
		union = append(union, words...)
	}
	return union
}
