package signal

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"unicode/utf8"
)

const (
	maximumTextBytes  = 4000
	fingerprintJoiner = "\n"
	languageLength    = 2
)

func NormalizeText(text string) string {
	valid := strings.ToValidUTF8(text, string(utf8.RuneError))
	withoutNull := strings.ReplaceAll(valid, "\x00", "")
	return truncateAtRuneBoundary(strings.TrimSpace(withoutNull), maximumTextBytes)
}

func CalculateFingerprint(source, externalID string) string {
	sum := sha256.Sum256([]byte(source + fingerprintJoiner + externalID))
	return hex.EncodeToString(sum[:])
}

func NormalizeLanguage(tag string) string {
	primary, _, _ := strings.Cut(strings.ReplaceAll(tag, "_", "-"), "-")
	lowered := strings.ToLower(primary)
	if !isLanguageCode(lowered) {
		return ""
	}
	return lowered
}

func isLanguageCode(language string) bool {
	return len(language) == languageLength && isLowercaseASCII(language[0]) && isLowercaseASCII(language[1])
}

func isLowercaseASCII(character byte) bool {
	return character >= 'a' && character <= 'z'
}

func truncateAtRuneBoundary(text string, maximumBytes int) string {
	if len(text) <= maximumBytes {
		return text
	}
	end := maximumBytes
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end]
}
