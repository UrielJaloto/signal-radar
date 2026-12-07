package signal

import (
	"strings"
	"unicode"
	"unicode/utf8"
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
	for _, letter := range text {
		if letter < utf8.RuneSelf {
			folded.WriteByte(lowerASCII(byte(letter)))
			continue
		}
		letter = unicode.ToLower(letter)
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

func lowerASCII(character byte) byte {
	if character >= 'A' && character <= 'Z' {
		return character + 'a' - 'A'
	}
	return character
}

func ExtractWords(text string) []string {
	folded := FoldText(text)
	words := []string{}
	start := -1
	for position, character := range folded {
		isInsideWord := isWordCharacter(character) || (start >= 0 && isWordSymbol(character))
		switch {
		case isInsideWord && start < 0:
			start = position
		case !isInsideWord && start >= 0:
			words = append(words, folded[start:position])
			start = -1
		}
	}
	if start >= 0 {
		words = append(words, folded[start:])
	}
	return words
}

func ReplaceSymbols(word string) string {
	return symbolSpellings.Replace(word)
}

func isCombiningMark(character rune) bool {
	return character >= firstCombiningMark && character <= lastCombiningMark
}

func isWordCharacter(character rune) bool {
	if character < utf8.RuneSelf {
		return character >= 'a' && character <= 'z' || character >= '0' && character <= '9' || character >= 'A' && character <= 'Z'
	}
	return unicode.IsLetter(character) || unicode.IsDigit(character)
}

func isWordSymbol(character rune) bool {
	return character == '+' || character == '#'
}
