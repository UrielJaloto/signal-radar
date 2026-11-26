package identifier

import (
	"bytes"
	"crypto/rand"
	"errors"
	"regexp"
	"testing"
	"time"
)

var idPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type fixedClock struct {
	now time.Time
}

func (c *fixedClock) Now() time.Time {
	return c.now
}

type failingReader struct{}

var errRandom = errors.New("random failed")

func (failingReader) Read([]byte) (int, error) {
	return 0, errRandom
}

func TestStamper_GenerateID_Format(t *testing.T) {
	clock := &fixedClock{now: time.Date(2026, 1, 2, 3, 4, 5, 678_000_000, time.UTC)}
	stamper := NewStamper(clock, bytes.NewReader(make([]byte, 16)))
	id := stamper.GenerateID()
	if id != "019b7ca9-8f2e-7000-8000-000000000000" || !idPattern.MatchString(id) || !stamper.Now().Equal(clock.now) {
		t.Fatalf("id = %s", id)
	}
}

func TestStamper_GenerateID_SortsByTime(t *testing.T) {
	clock := &fixedClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	stamper := NewStamper(clock, rand.Reader)
	first := stamper.GenerateID()
	clock.now = clock.now.Add(time.Millisecond)
	if second := stamper.GenerateID(); first >= second {
		t.Fatalf("first = %s, second = %s", first, second)
	}
}

func TestStamper_GenerateID_Unique(t *testing.T) {
	stamper := NewStamper(&fixedClock{now: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}, rand.Reader)
	seen := make(map[string]bool, 10_000)
	for range 10_000 {
		id := stamper.GenerateID()
		if seen[id] || !idPattern.MatchString(id) {
			t.Fatalf("duplicate or malformed id %s", id)
		}
		seen[id] = true
	}
}

func TestStamper_GenerateID_RandomFailure(t *testing.T) {
	defer func() {
		recovered, isError := recover().(error)
		if !isError || !errors.Is(recovered, errRandom) {
			t.Fatalf("recovered = %v, want an error wrapping %v", recovered, errRandom)
		}
	}()
	NewStamper(&fixedClock{}, failingReader{}).GenerateID()
}
