package signal

import (
	"slices"
	"testing"
)

func TestFoldText_Cases(t *testing.T) {
	cases := []struct {
		text string
		want string
	}{
		{text: "Programação", want: "programacao"},
		{text: "ÁRVORE", want: "arvore"},
		{text: "naïve", want: "naive"},
		{text: "Go", want: "go"},
		{text: "é", want: "e"},
		{text: "Straße", want: "strasse"},
		{text: "Łódź", want: "lodz"},
		{text: "Æsir Œuvre Øre Þing Đak", want: "aesir oeuvre ore thing dak"},
		{text: "ΩMEGA 日本", want: "ωmega 日本"},
	}
	for _, testCase := range cases {
		t.Run(testCase.text, func(t *testing.T) {
			if got := FoldText(testCase.text); got != testCase.want {
				t.Fatalf("FoldText = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestExtractWords_Cases(t *testing.T) {
	cases := []struct {
		text string
		want []string
	}{
		{text: "I like C++, c# and #golang!", want: []string{"i", "like", "c++", "c#", "and", "golang"}},
		{text: "Programação", want: []string{"programacao"}},
		{text: "  !!  ", want: []string{}},
		{text: "東京 Ωmega2", want: []string{"東京", "ωmega2"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.text, func(t *testing.T) {
			if got := ExtractWords(testCase.text); !slices.Equal(got, testCase.want) {
				t.Fatalf("ExtractWords = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestReplaceSymbols_Cases(t *testing.T) {
	cases := []struct {
		word string
		want string
	}{
		{word: "c++", want: "cplusplus"},
		{word: "c#", want: "csharp"},
		{word: "go", want: "go"},
	}
	for _, testCase := range cases {
		t.Run(testCase.word, func(t *testing.T) {
			if got := ReplaceSymbols(testCase.word); got != testCase.want {
				t.Fatalf("ReplaceSymbols = %q, want %q", got, testCase.want)
			}
		})
	}
}
