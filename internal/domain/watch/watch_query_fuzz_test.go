package watch

import (
	"errors"
	"testing"
)

func FuzzParseQuery(f *testing.F) {
	for _, seed := range []string{"", "go", `"rust lang" AND -java`, "(a OR b) AND c", "((((", `"unterminated`, "a AND", "NOT NOT x"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, text string) {
		_, err := ParseQuery(text)
		if err == nil {
			return
		}
		var queryError *QueryError
		if !errors.As(err, &queryError) {
			t.Fatalf("ParseQuery(%q) error %v is not a QueryError", text, err)
		}
		if queryError.Position < 0 || queryError.Position > len(text) {
			t.Fatalf("ParseQuery(%q) position %d outside the text", text, queryError.Position)
		}
	})
}
