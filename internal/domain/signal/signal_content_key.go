package signal

import (
	"slices"
	"strings"
)

const (
	contentKeySeparator = "|"
	wordSeparator       = " "
)

func BuildContentKey(organization, title string, stopWords []string) string {
	foldedStopWords := ExtractWords(strings.Join(stopWords, wordSeparator))
	foldedTitle := joinSignificantWords(title, foldedStopWords)
	if foldedTitle == "" {
		return ""
	}
	return joinSignificantWords(organization, foldedStopWords) + contentKeySeparator + foldedTitle
}

func joinSignificantWords(text string, stopWords []string) string {
	words := ExtractWords(text)
	significant := slices.DeleteFunc(words, func(word string) bool { return slices.Contains(stopWords, word) })
	return strings.Join(significant, wordSeparator)
}
