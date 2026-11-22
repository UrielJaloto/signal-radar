package watch

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestParseQuery_Valid(t *testing.T) {
	cases := []struct {
		text      string
		wantTerms [][]string
	}{
		{text: "golang", wantTerms: [][]string{{"golang"}}},
		{text: "golang job", wantTerms: [][]string{{"golang"}, {"job"}}},
		{text: "golang OR rust", wantTerms: [][]string{{"golang"}, {"rust"}}},
		{text: "golang (job OR hiring) -senior", wantTerms: [][]string{{"golang"}, {"job"}, {"hiring"}}},
		{text: `"remote go" brazil`, wantTerms: [][]string{{"remote", "go"}, {"brazil"}}},
		{text: "go or rust", wantTerms: [][]string{{"go"}, {"or"}, {"rust"}}},
		{text: "Programação --golang", wantTerms: [][]string{{"programacao"}, {"golang"}}},
	}
	for _, testCase := range cases {
		t.Run(testCase.text, func(t *testing.T) {
			query, err := ParseQuery(testCase.text)
			if err != nil {
				t.Fatal(err)
			}
			if query.Text() != testCase.text {
				t.Fatalf("text = %q, want %q", query.Text(), testCase.text)
			}
			if got := termWords(query.Terms()); !reflect.DeepEqual(got, testCase.wantTerms) {
				t.Fatalf("terms = %v, want %v", got, testCase.wantTerms)
			}
		})
	}
}

func termWords(terms []Term) [][]string {
	words := [][]string{}
	for _, term := range terms {
		words = append(words, term.Words())
	}
	return words
}

func TestParseQuery_Invalid(t *testing.T) {
	cases := []struct {
		text     string
		reason   string
		position int
	}{
		{text: "", reason: ReasonEmptyQuery, position: 0},
		{text: "   ", reason: ReasonEmptyQuery, position: 0},
		{text: "(golang", reason: ReasonUnbalancedParenthesis, position: 0},
		{text: "golang)", reason: ReasonUnbalancedParenthesis, position: 6},
		{text: `"remote go`, reason: ReasonUnterminatedPhrase, position: 0},
		{text: "a", reason: ReasonTermTooShort, position: 0},
		{text: strings.Repeat("x", 61), reason: ReasonTermTooLong, position: 0},
		{text: strings.TrimSpace(strings.Repeat("ab ", 21)), reason: ReasonTooManyTerms, position: 60},
		{text: "((((a1))))", reason: ReasonNestingTooDeep, position: 3},
		{text: "golang OR", reason: ReasonDanglingOperator, position: 7},
		{text: "OR golang", reason: ReasonDanglingOperator, position: 0},
		{text: "-golang", reason: ReasonOnlyExclusions, position: 0},
		{text: "golang OR -rust", reason: ReasonExclusionInsideOR, position: 10},
		{text: "golang OR -(a1 b1)", reason: ReasonExclusionInsideOR, position: 10},
		{text: "golang -", reason: ReasonDanglingOperator, position: 7},
		{text: "golang (", reason: ReasonUnbalancedParenthesis, position: 7},
		{text: "golang ()", reason: ReasonEmptyGroup, position: 7},
		{text: ") golang", reason: ReasonUnbalancedParenthesis, position: 0},
		{text: `golang ""`, reason: ReasonTermTooShort, position: 7},
		{text: "golang (a1 -b1 b2", reason: ReasonUnbalancedParenthesis, position: 7},
		{text: "golang OR (a1 OR )", reason: ReasonDanglingOperator, position: 14},
		{text: "golang -(a1 OR", reason: ReasonDanglingOperator, position: 12},
		{text: "golang (b1)) cc", reason: ReasonUnbalancedParenthesis, position: 11},
		{text: "golang (a1 OR -b1)", reason: ReasonExclusionInsideOR, position: 14},
		{text: "(-a1 -b1)", reason: ReasonOnlyExclusions, position: 0},
		{text: "golang OR (-a1 -b1)", reason: ReasonOnlyExclusions, position: 0},
	}
	for _, testCase := range cases {
		t.Run(testCase.text, func(t *testing.T) {
			_, err := ParseQuery(testCase.text)
			var queryError *QueryError
			if !errors.As(err, &queryError) || !errors.Is(err, ErrInvalidQuery) {
				t.Fatalf("error = %v, want a *QueryError", err)
			}
			if queryError.Reason != testCase.reason || queryError.Position != testCase.position {
				t.Fatalf("error = %q at %d, want %q at %d", queryError.Reason, queryError.Position, testCase.reason, testCase.position)
			}
		})
	}
}

func TestQueryError_Message(t *testing.T) {
	_, err := ParseQuery("a")
	if err.Error() != "invalid query at position 0: term too short" {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestQuery_Terms_Order(t *testing.T) {
	query, err := ParseQuery("b1 (a1 OR c1)")
	if err != nil {
		t.Fatal(err)
	}
	if got := termWords(query.Terms()); !reflect.DeepEqual(got, [][]string{{"b1"}, {"a1"}, {"c1"}}) {
		t.Fatalf("terms = %v", got)
	}
}

func TestQuery_Terms_Flags(t *testing.T) {
	query, _ := ParseQuery(`"remote go" brazil`)
	terms := query.Terms()
	if !terms[0].IsPhrase() || terms[1].IsPhrase() || terms[0].IsExcluded() {
		t.Fatalf("terms = %+v", terms)
	}
}

func TestQuery_Expression_Tree(t *testing.T) {
	query, err := ParseQuery("golang (job OR hiring) -senior")
	if err != nil {
		t.Fatal(err)
	}
	want := AllExpression{Children: []Expression{
		termExpression(false, "golang"),
		AnyExpression{Children: []Expression{termExpression(false, "job"), termExpression(false, "hiring")}},
		NotExpression{Child: termExpression(true, "senior")},
	}}
	first := query.Expression()
	if !reflect.DeepEqual(first, want) {
		t.Fatalf("expression = %#v, want %#v", first, want)
	}
	root := first.(AllExpression)
	root.Children[0] = termExpression(false, "changed")
	root.Children[1].(AnyExpression).Children[0] = termExpression(false, "changed")
	if second := query.Expression(); !reflect.DeepEqual(second, want) {
		t.Fatalf("expression after mutation = %#v, want %#v", second, want)
	}
}

func TestQuery_Expression_ReturnsCopiedWords(t *testing.T) {
	query, _ := ParseQuery("golang")
	query.Expression().(TermExpression).Term.words[0] = "changed"
	if got := query.Terms()[0].Words(); !slices.Equal(got, []string{"golang"}) {
		t.Fatalf("words = %v", got)
	}
}

func TestExpression_MarkerMethods(t *testing.T) {
	for _, expression := range []Expression{TermExpression{}, AllExpression{}, AnyExpression{}, NotExpression{}} {
		expression.isExpression()
	}
}

func TestMarkExcludedTerms_UnknownExpression(t *testing.T) {
	var unknown Expression
	if got := markExcludedTerms(unknown, false); got != nil {
		t.Fatalf("expression = %#v, want nil", got)
	}
}

func termExpression(isExcluded bool, words ...string) TermExpression {
	return TermExpression{Term: Term{words: words, isExcluded: isExcluded}}
}
