package page

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewLimit_Cases(t *testing.T) {
	cases := []struct {
		name  string
		value int
		want  Limit
		err   error
	}{
		{name: "negative", value: -1, err: ErrInvalidLimit},
		{name: "zero means default", value: 0, want: DefaultLimit},
		{name: "minimum", value: 1, want: 1},
		{name: "default", value: 25, want: 25},
		{name: "maximum", value: 100, want: MaximumLimit},
		{name: "above maximum", value: 101, err: ErrInvalidLimit},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			limit, err := NewLimit(testCase.value)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if limit != testCase.want {
				t.Fatalf("limit = %d, want %d", limit, testCase.want)
			}
		})
	}
}

func TestNewCursor_Cases(t *testing.T) {
	publishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name        string
		publishedAt time.Time
		id          string
		err         error
	}{
		{name: "zero time", id: "01J", err: ErrInvalidCursor},
		{name: "empty id", publishedAt: publishedAt, err: ErrInvalidCursor},
		{name: "valid", publishedAt: publishedAt, id: "01J"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			cursor, err := NewCursor(testCase.publishedAt, testCase.id)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (cursor.ID() != testCase.id || !cursor.PublishedAt().Equal(testCase.publishedAt)) {
				t.Fatalf("cursor = %+v, want %v %s", cursor, testCase.publishedAt, testCase.id)
			}
		})
	}
}

func TestCursor_Encode_RoundTrip(t *testing.T) {
	cursor, err := NewCursor(time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC), "01JABCDEFGHJKMNPQRSTVWXYZ0")
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseCursor(cursor.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if parsed != cursor {
		t.Fatalf("parsed = %+v, want %+v", parsed, cursor)
	}
	if parsed.IsZero() {
		t.Fatal("parsed cursor is zero")
	}
}

func TestParseCursor_Cases(t *testing.T) {
	encode := func(text string) string { return base64.RawURLEncoding.EncodeToString([]byte(text)) }
	cases := []struct {
		name    string
		encoded string
		err     error
	}{
		{name: "empty", encoded: ""},
		{name: "invalid base64", encoded: "!!", err: ErrInvalidCursor},
		{name: "missing dot", encoded: encode("abc"), err: ErrInvalidCursor},
		{name: "non-integer time", encoded: encode("x.id"), err: ErrInvalidCursor},
		{name: "empty id", encoded: encode("1."), err: ErrInvalidCursor},
		{name: "too long", encoded: strings.Repeat("A", 257), err: ErrInvalidCursor},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			cursor, err := ParseCursor(testCase.encoded)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if !cursor.IsZero() {
				t.Fatalf("cursor = %+v, want zero", cursor)
			}
		})
	}
}

func TestParseRequest_Cases(t *testing.T) {
	cursor, _ := NewCursor(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), "a1")
	parsed, limit, err := ParseRequest(cursor.Encode(), 0)
	if err != nil || parsed != cursor || limit != DefaultLimit {
		t.Fatalf("request = %+v %d %v", parsed, limit, err)
	}
	if _, _, err := ParseRequest("", 101); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidLimit)
	}
	if _, _, err := ParseRequest("!!", 1); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidCursor)
	}
}

func TestCursor_EncodeNext_Cases(t *testing.T) {
	cursor, _ := NewCursor(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), "a1")
	if (Cursor{}).EncodeNext() != "" || cursor.EncodeNext() != cursor.Encode() {
		t.Fatal("unexpected encoding")
	}
}
