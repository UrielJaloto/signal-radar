package page

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultLimit = 25
	MaximumLimit = 100

	maximumEncodedCursorLength = 256
	cursorSeparator            = "."
)

var (
	ErrInvalidLimit  = errors.New("invalid page limit")
	ErrInvalidCursor = errors.New("invalid page cursor")
)

type Limit int

func NewLimit(value int) (Limit, error) {
	if value == 0 {
		return DefaultLimit, nil
	}
	if value < 1 || value > MaximumLimit {
		return 0, ErrInvalidLimit
	}
	return Limit(value), nil
}

type Cursor struct {
	publishedAt time.Time
	id          string
}

func NewCursor(publishedAt time.Time, id string) (Cursor, error) {
	if publishedAt.IsZero() || id == "" {
		return Cursor{}, ErrInvalidCursor
	}
	return Cursor{publishedAt: publishedAt.UTC(), id: id}, nil
}

func ParseCursor(encoded string) (Cursor, error) {
	if encoded == "" {
		return Cursor{}, nil
	}
	if len(encoded) > maximumEncodedCursorLength {
		return Cursor{}, ErrInvalidCursor
	}
	decoded, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return Cursor{}, ErrInvalidCursor
	}
	return parseCursorText(string(decoded))
}

func parseCursorText(text string) (Cursor, error) {
	nanoseconds, id, isFound := strings.Cut(text, cursorSeparator)
	if !isFound {
		return Cursor{}, ErrInvalidCursor
	}
	unixNanoseconds, err := strconv.ParseInt(nanoseconds, 10, 64)
	if err != nil {
		return Cursor{}, ErrInvalidCursor
	}
	return NewCursor(time.Unix(0, unixNanoseconds), id)
}

func (c Cursor) PublishedAt() time.Time {
	return c.publishedAt
}

func (c Cursor) ID() string {
	return c.id
}

func (c Cursor) IsZero() bool {
	return c.publishedAt.IsZero() && c.id == ""
}

func (c Cursor) Encode() string {
	text := strconv.FormatInt(c.publishedAt.UnixNano(), 10) + cursorSeparator + c.id
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

func ParseRequest(encodedCursor string, limit int) (Cursor, Limit, error) {
	parsedLimit, err := NewLimit(limit)
	if err != nil {
		return Cursor{}, 0, err
	}
	cursor, err := ParseCursor(encodedCursor)
	if err != nil {
		return Cursor{}, 0, err
	}
	return cursor, parsedLimit, nil
}

func EncodeNext(cursor Cursor) string {
	if cursor.IsZero() {
		return ""
	}
	return cursor.Encode()
}
