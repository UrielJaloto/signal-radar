package watch

import (
	"strings"
	"unicode"
)

const (
	firstCombiningMark = '̀'
	lastCombiningMark  = 'ͯ'
)

var foldedLetters = map[rune]string{
	'à': "a", 'á': "a", 'â': "a", 'ã': "a", 'ä': "a", 'å': "a", 'ā': "a", 'ă': "a", 'ą': "a",
	'æ': "ae",
	'ç': "c", 'ć': "c", 'ĉ': "c", 'ċ': "c", 'č': "c",
	'ð': "d", 'ď': "d", 'đ': "d",
	'è': "e", 'é': "e", 'ê': "e", 'ë': "e", 'ē': "e", 'ĕ': "e", 'ė': "e", 'ę': "e", 'ě': "e",
	'ĝ': "g", 'ğ': "g", 'ġ': "g", 'ģ': "g",
	'ĥ': "h", 'ħ': "h",
	'ì': "i", 'í': "i", 'î': "i", 'ï': "i", 'ĩ': "i", 'ī': "i", 'ĭ': "i", 'į': "i", 'ı': "i",
	'ĳ': "ij",
	'ĵ': "j",
	'ķ': "k", 'ĸ': "k",
	'ĺ': "l", 'ļ': "l", 'ľ': "l", 'ŀ': "l", 'ł': "l",
	'ñ': "n", 'ń': "n", 'ņ': "n", 'ň': "n", 'ŉ': "n", 'ŋ': "n",
	'ò': "o", 'ó': "o", 'ô': "o", 'õ': "o", 'ö': "o", 'ø': "o", 'ō': "o", 'ŏ': "o", 'ő': "o",
	'œ': "oe",
	'ŕ': "r", 'ŗ': "r", 'ř': "r",
	'ß': "ss", 'ś': "s", 'ŝ': "s", 'ş': "s", 'š': "s", 'ſ': "s",
	'ţ': "t", 'ť': "t", 'ŧ': "t",
	'þ': "th",
	'ù': "u", 'ú': "u", 'û': "u", 'ü': "u", 'ũ': "u", 'ū': "u", 'ŭ': "u", 'ů': "u", 'ű': "u", 'ų': "u",
	'ŵ': "w",
	'ý': "y", 'ÿ': "y", 'ŷ': "y",
	'ź': "z", 'ż': "z", 'ž': "z",
}

var symbolSpellings = strings.NewReplacer("+", "plus", "#", "sharp")

func FoldText(text string) string {
	var folded strings.Builder
	folded.Grow(len(text))
	for _, letter := range strings.ToLower(text) {
		if isCombiningMark(letter) {
			continue
		}
		if replacement, isFolded := foldedLetters[letter]; isFolded {
			folded.WriteString(replacement)
			continue
		}
		folded.WriteRune(letter)
	}
	return folded.String()
}

func ExtractWords(text string) []string {
	words := []string{}
	var word strings.Builder
	for _, character := range FoldText(text) {
		if isWordCharacter(character) || (word.Len() > 0 && isWordSymbol(character)) {
			word.WriteRune(character)
			continue
		}
		words = appendWord(words, &word)
	}
	return appendWord(words, &word)
}

func ReplaceSymbols(word string) string {
	return symbolSpellings.Replace(word)
}

func isCombiningMark(character rune) bool {
	return character >= firstCombiningMark && character <= lastCombiningMark
}

func isWordCharacter(character rune) bool {
	return unicode.IsLetter(character) || unicode.IsDigit(character)
}

func isWordSymbol(character rune) bool {
	return character == '+' || character == '#'
}

func appendWord(words []string, word *strings.Builder) []string {
	if word.Len() == 0 {
		return words
	}
	words = append(words, word.String())
	word.Reset()
	return words
}
