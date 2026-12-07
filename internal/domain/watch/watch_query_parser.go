package watch

import (
	"unicode"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const (
	minimumWordLength = 2
	maximumWordLength = 60
	maximumTerms      = 20
	maximumNesting    = 3
	operatorOR        = "OR"
	phraseQuote       = '"'
)

const (
	tokenEnd = iota
	tokenWord
	tokenPhrase
	tokenOpen
	tokenClose
	tokenMinus
	tokenOR
)

var symbolTokens = map[rune]int{'(': tokenOpen, ')': tokenClose, '-': tokenMinus}

type token struct {
	kind     int
	text     string
	position int
	width    int
}

func (t token) startsOperand() bool {
	return t.kind == tokenWord || t.kind == tokenPhrase || t.kind == tokenOpen || t.kind == tokenMinus
}

type parsedNode struct {
	expression Expression
	position   int
}

type queryParser struct {
	tokens    []token
	index     int
	termCount int
}

func parseExpression(text []rune) (Expression, error) {
	tokens, err := tokenizeQuery(text)
	if err != nil {
		return Expression{}, err
	}
	parser := &queryParser{tokens: tokens}
	root, err := parser.parseAnyExpression(0)
	if err != nil {
		return Expression{}, err
	}
	if next := parser.peek(); next.kind != tokenEnd {
		return Expression{}, &QueryError{Position: next.position, Reason: ReasonUnbalancedParenthesis}
	}
	return root.expression, nil
}

func tokenizeQuery(text []rune) ([]token, error) {
	tokens := []token{}
	for position := 0; position < len(text); {
		if unicode.IsSpace(text[position]) {
			position++
			continue
		}
		next, err := readToken(text, position)
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, next)
		position += next.width
	}
	return append(tokens, token{kind: tokenEnd, position: len(text)}), nil
}

func readToken(text []rune, position int) (token, error) {
	character := text[position]
	if kind, isSymbol := symbolTokens[character]; isSymbol {
		return token{kind: kind, text: string(character), position: position, width: 1}, nil
	}
	if character == phraseQuote {
		return readPhrase(text, position)
	}
	return readWord(text, position), nil
}

func readPhrase(text []rune, position int) (token, error) {
	for end := position + 1; end < len(text); end++ {
		if text[end] == phraseQuote {
			return token{kind: tokenPhrase, text: string(text[position+1 : end]), position: position, width: end - position + 1}, nil
		}
	}
	return token{}, &QueryError{Position: position, Reason: ReasonUnterminatedPhrase}
}

func readWord(text []rune, position int) token {
	end := position
	for end < len(text) && !isWordBoundary(text[end]) {
		end++
	}
	word := string(text[position:end])
	kind := tokenWord
	if word == operatorOR {
		kind = tokenOR
	}
	return token{kind: kind, text: word, position: position, width: end - position}
}

func isWordBoundary(character rune) bool {
	return unicode.IsSpace(character) || character == '(' || character == ')' || character == phraseQuote
}

func (p *queryParser) peek() token {
	return p.tokens[p.index]
}

func (p *queryParser) readNextToken() token {
	current := p.tokens[p.index]
	p.index++
	return current
}

func (p *queryParser) parseAnyExpression(depth int) (parsedNode, error) {
	first, err := p.parseAllExpression(depth)
	if err != nil {
		return parsedNode{}, err
	}
	children := []parsedNode{first}
	for p.peek().kind == tokenOR {
		operator := p.readNextToken()
		if !p.peek().startsOperand() {
			return parsedNode{}, &QueryError{Position: operator.position, Reason: ReasonDanglingOperator}
		}
		child, err := p.parseAllExpression(depth)
		if err != nil {
			return parsedNode{}, err
		}
		children = append(children, child)
	}
	return combineAny(children)
}

func combineAny(children []parsedNode) (parsedNode, error) {
	if len(children) == 1 {
		return children[0], nil
	}
	for _, child := range children {
		if child.expression.Operator == OperatorNot {
			return parsedNode{}, &QueryError{Position: child.position, Reason: ReasonExclusionInsideOR}
		}
	}
	return parsedNode{expression: Expression{Operator: OperatorAny, Children: extractExpressions(children)}, position: children[0].position}, nil
}

func (p *queryParser) parseAllExpression(depth int) (parsedNode, error) {
	children := []parsedNode{}
	for p.peek().startsOperand() {
		child, err := p.parseUnary(depth)
		if err != nil {
			return parsedNode{}, err
		}
		children = append(children, child)
	}
	if len(children) == 0 {
		return parsedNode{}, p.describeMissingOperand()
	}
	if len(children) == 1 {
		return children[0], nil
	}
	return parsedNode{expression: Expression{Operator: OperatorAll, Children: extractExpressions(children)}, position: children[0].position}, nil
}

func (p *queryParser) describeMissingOperand() error {
	current := p.peek()
	if current.kind == tokenOR {
		return &QueryError{Position: current.position, Reason: ReasonDanglingOperator}
	}
	return &QueryError{Position: current.position, Reason: ReasonUnbalancedParenthesis}
}

func (p *queryParser) parseUnary(depth int) (parsedNode, error) {
	if p.peek().kind != tokenMinus {
		return p.parsePrimary(depth)
	}
	minus := p.readNextToken()
	if !p.peek().startsOperand() {
		return parsedNode{}, &QueryError{Position: minus.position, Reason: ReasonDanglingOperator}
	}
	child, err := p.parseUnary(depth)
	if err != nil {
		return parsedNode{}, err
	}
	return parsedNode{expression: Expression{Operator: OperatorNot, Children: []Expression{child.expression}}, position: minus.position}, nil
}

func (p *queryParser) parsePrimary(depth int) (parsedNode, error) {
	if p.peek().kind == tokenOpen {
		return p.parseGroup(depth)
	}
	return p.parseTerm()
}

func (p *queryParser) parseGroup(depth int) (parsedNode, error) {
	open := p.readNextToken()
	if depth >= maximumNesting {
		return parsedNode{}, &QueryError{Position: open.position, Reason: ReasonNestingTooDeep}
	}
	if err := p.validateGroupStart(open); err != nil {
		return parsedNode{}, err
	}
	inner, err := p.parseAnyExpression(depth + 1)
	if err != nil {
		return parsedNode{}, err
	}
	if p.readNextToken().kind != tokenClose {
		return parsedNode{}, &QueryError{Position: open.position, Reason: ReasonUnbalancedParenthesis}
	}
	return parsedNode{expression: inner.expression, position: open.position}, nil
}

func (p *queryParser) validateGroupStart(open token) error {
	switch p.peek().kind {
	case tokenEnd:
		return &QueryError{Position: open.position, Reason: ReasonUnbalancedParenthesis}
	case tokenClose:
		return &QueryError{Position: open.position, Reason: ReasonEmptyGroup}
	}
	return nil
}

func (p *queryParser) parseTerm() (parsedNode, error) {
	current := p.readNextToken()
	words := signal.ExtractWords(current.text)
	if reason, isInvalid := validateTermWords(words); isInvalid {
		return parsedNode{}, &QueryError{Position: current.position, Reason: reason}
	}
	p.termCount++
	if p.termCount > maximumTerms {
		return parsedNode{}, &QueryError{Position: current.position, Reason: ReasonTooManyTerms}
	}
	return parsedNode{expression: Expression{Operator: OperatorTerm, Term: Term{words: words}}, position: current.position}, nil
}

func validateTermWords(words []string) (string, bool) {
	if len(words) == 0 {
		return ReasonTermTooShort, true
	}
	for _, word := range words {
		length := utf8.RuneCountInString(word)
		if length < minimumWordLength {
			return ReasonTermTooShort, true
		}
		if length > maximumWordLength {
			return ReasonTermTooLong, true
		}
	}
	return "", false
}

func extractExpressions(nodes []parsedNode) []Expression {
	expressions := make([]Expression, len(nodes))
	for index, node := range nodes {
		expressions[index] = node.expression
	}
	return expressions
}
