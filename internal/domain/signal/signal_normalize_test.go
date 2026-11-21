package signal

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNormalizeText_Cases(t *testing.T) {
	cases := []struct {
		name  string
		text  string
		check func(normalized string) bool
	}{
		{name: "null and spaces", text: "  a\x00b  ", check: func(normalized string) bool { return normalized == "ab" }},
		{name: "invalid byte", text: "a\xffb", check: func(normalized string) bool { return strings.ContainsRune(normalized, utf8.RuneError) }},
		{name: "4001 ascii bytes", text: strings.Repeat("a", 4001), check: func(normalized string) bool { return len(normalized) == 4000 }},
		{name: "rune not split", text: strings.Repeat("a", 3999) + "é", check: func(normalized string) bool {
			return len(normalized) == 3999 && utf8.ValidString(normalized)
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if normalized := NormalizeText(testCase.text); !testCase.check(normalized) {
				t.Fatalf("NormalizeText = %q", normalized)
			}
		})
	}
}

func TestCalculateFingerprint_Known(t *testing.T) {
	sum := sha256.Sum256([]byte("bluesky\ndid:plc:abc/3k"))
	if got := CalculateFingerprint("bluesky", "did:plc:abc/3k"); got != hex.EncodeToString(sum[:]) {
		t.Fatalf("fingerprint = %s", got)
	}
}

func TestNormalizeLanguage_Cases(t *testing.T) {
	cases := []struct {
		tag  string
		want string
	}{
		{tag: "pt", want: "pt"},
		{tag: "PT", want: "pt"},
		{tag: "pt-BR", want: "pt"},
		{tag: "en_US", want: "en"},
		{tag: "por", want: ""},
		{tag: "", want: ""},
		{tag: "1a", want: ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.tag, func(t *testing.T) {
			if got := NormalizeLanguage(testCase.tag); got != testCase.want {
				t.Fatalf("NormalizeLanguage = %q, want %q", got, testCase.want)
			}
		})
	}
}
