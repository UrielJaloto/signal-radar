package target

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

var changedAt = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func buildTargetInState(t *testing.T, state string) Target {
	t.Helper()
	built, err := NewTarget(FormatGreenhouse, "acme", OriginDiscovered)
	if err != nil {
		t.Fatal(err)
	}
	moves := map[string]func(*Target) error{
		StateCandidate: func(*Target) error { return nil },
		StateActive:    func(target *Target) error { return target.Activate(changedAt) },
		StateRejected:  func(target *Target) error { return target.Reject(changedAt) },
		StatePaused: func(target *Target) error {
			return errors.Join(target.Activate(changedAt), target.Pause(changedAt))
		},
	}
	if err := moves[state](&built); err != nil {
		t.Fatal(err)
	}
	return built
}

func TestNewTarget_Cases(t *testing.T) {
	cases := []struct {
		name      string
		format    string
		reference string
		origin    string
		err       error
	}{
		{name: "slug", format: FormatLever, reference: "acme-labs", origin: OriginConfigured},
		{name: "63-character slug", format: FormatAshby, reference: "a" + strings.Repeat("b", 62), origin: OriginProbed},
		{name: "64-character slug", format: FormatAshby, reference: "a" + strings.Repeat("b", 63), origin: OriginProbed, err: ErrInvalidTarget},
		{name: "slug with a slash", format: FormatGreenhouse, reference: "a/b", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "slug with dots", format: FormatGreenhouse, reference: "..", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "slug starting with a hyphen", format: FormatGreenhouse, reference: "-acme", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "uppercase slug", format: FormatGreenhouse, reference: "Acme", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "https feed", format: FormatRSS, reference: "https://blog.example.com/feed.xml", origin: OriginConfigured},
		{name: "http feed", format: FormatAtom, reference: "http://blog.example.com/feed.xml", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "feed with credentials", format: FormatAtom, reference: "https://user:pass@example.com/feed", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "feed without host", format: FormatRSS, reference: "https:///feed", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "unparsable page", format: FormatStructuredData, reference: "https://example.com/%zz", origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "2049-byte page", format: FormatStructuredData, reference: "https://example.com/" + strings.Repeat("a", 2029), origin: OriginConfigured, err: ErrInvalidTarget},
		{name: "unknown format", format: "workday", reference: "acme", origin: OriginConfigured, err: ErrUnknownFormat},
		{name: "unknown origin", format: FormatLever, reference: "acme", origin: "imported", err: ErrUnknownOrigin},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			created, err := NewTarget(testCase.format, testCase.reference, testCase.origin)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err != nil {
				return
			}
			isExpected := created.Format() == testCase.format && created.Reference() == testCase.reference &&
				created.Origin() == testCase.origin && created.State() == StateCandidate && created.ChangedAt().IsZero()
			if !isExpected || created.Key() != testCase.format+":"+testCase.reference {
				t.Fatalf("target = %+v", created)
			}
		})
	}
}

func TestTarget_Transitions(t *testing.T) {
	later := changedAt.Add(time.Hour)
	transitions := map[string]func(*Target) error{
		"activate": func(target *Target) error { return target.Activate(later) },
		"reject":   func(target *Target) error { return target.Reject(later) },
		"pause":    func(target *Target) error { return target.Pause(later) },
	}
	cases := []struct {
		from       string
		transition string
		want       string
	}{
		{from: StateCandidate, transition: "activate", want: StateActive},
		{from: StateCandidate, transition: "reject", want: StateRejected},
		{from: StateCandidate, transition: "pause"},
		{from: StateActive, transition: "activate"},
		{from: StateActive, transition: "reject"},
		{from: StateActive, transition: "pause", want: StatePaused},
		{from: StateRejected, transition: "activate", want: StateActive},
		{from: StateRejected, transition: "reject", want: StateRejected},
		{from: StateRejected, transition: "pause"},
		{from: StatePaused, transition: "activate", want: StateActive},
		{from: StatePaused, transition: "reject"},
		{from: StatePaused, transition: "pause", want: StatePaused},
	}
	for _, testCase := range cases {
		t.Run(testCase.from+" "+testCase.transition, func(t *testing.T) {
			moved := buildTargetInState(t, testCase.from)
			err := transitions[testCase.transition](&moved)
			if testCase.want == "" {
				if !errors.Is(err, ErrInvalidTargetTransition) || moved.State() != testCase.from || !moved.ChangedAt().Before(later) {
					t.Fatalf("error = %v, state = %s", err, moved.State())
				}
				return
			}
			if err != nil || moved.State() != testCase.want || !moved.ChangedAt().Equal(later) {
				t.Fatalf("error = %v, state = %s, changed at %v", err, moved.State(), moved.ChangedAt())
			}
		})
	}
}

func TestTarget_RecordSuccess_Cases(t *testing.T) {
	active := buildTargetInState(t, StateActive)
	if err := active.RecordFailure(changedAt); err != nil {
		t.Fatal(err)
	}
	if err := active.RecordSuccess(changedAt.Add(time.Minute), 12); err != nil {
		t.Fatal(err)
	}
	want := Health{LastSuccessAt: changedAt.Add(time.Minute), LastFailureAt: changedAt, Items: 12}
	if active.Health() != want {
		t.Fatalf("health = %+v, want %+v", active.Health(), want)
	}
	for _, state := range []string{StateCandidate, StateRejected, StatePaused} {
		inactive := buildTargetInState(t, state)
		if err := inactive.RecordSuccess(changedAt, 1); !errors.Is(err, ErrInvalidTargetTransition) {
			t.Fatalf("%s: error = %v, want %v", state, err, ErrInvalidTargetTransition)
		}
	}
}

func TestTarget_RecordFailure_PausesAtTheTenthFailure(t *testing.T) {
	active := buildTargetInState(t, StateActive)
	for failure := 1; failure < MaximumConsecutiveFailures; failure++ {
		if err := active.RecordFailure(changedAt.Add(time.Duration(failure) * time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if active.State() != StateActive || active.Health().ConsecutiveFailures != 9 {
		t.Fatalf("after 9 failures: state = %s, health = %+v", active.State(), active.Health())
	}
	tenth := changedAt.Add(time.Hour)
	if err := active.RecordFailure(tenth); err != nil {
		t.Fatal(err)
	}
	if active.State() != StatePaused || !active.ChangedAt().Equal(tenth) || active.Health().ConsecutiveFailures != 10 {
		t.Fatalf("after 10 failures: state = %s, health = %+v", active.State(), active.Health())
	}
	if err := active.RecordFailure(tenth); !errors.Is(err, ErrInvalidTargetTransition) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidTargetTransition)
	}
}

func TestTarget_Activate_ResetsHealth(t *testing.T) {
	paused := buildTargetInState(t, StateActive)
	for range MaximumConsecutiveFailures {
		if err := paused.RecordFailure(changedAt); err != nil {
			t.Fatal(err)
		}
	}
	if err := paused.Activate(changedAt.Add(PausedProbeDelay)); err != nil {
		t.Fatal(err)
	}
	if paused.Health() != (Health{}) {
		t.Fatalf("health = %+v", paused.Health())
	}
}

func TestTarget_CanProbe_Windows(t *testing.T) {
	cases := []struct {
		name  string
		state string
		since time.Duration
		want  bool
	}{
		{name: "candidate", state: StateCandidate, since: 0, want: true},
		{name: "active", state: StateActive, since: 365 * 24 * time.Hour, want: false},
		{name: "rejected 29 days ago", state: StateRejected, since: 29 * 24 * time.Hour, want: false},
		{name: "rejected 30 days ago", state: StateRejected, since: 30 * 24 * time.Hour, want: true},
		{name: "paused 23 hours ago", state: StatePaused, since: 23 * time.Hour, want: false},
		{name: "paused 24 hours ago", state: StatePaused, since: 24 * time.Hour, want: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			probed := buildTargetInState(t, testCase.state)
			if got := probed.CanProbe(changedAt.Add(testCase.since)); got != testCase.want {
				t.Fatalf("can probe = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestFormats_Lists(t *testing.T) {
	if len(States()) != 4 || !slices.Equal(Origins(), []string{OriginConfigured, OriginDiscovered, OriginProbed}) || BuildKey(FormatLever, "acme") != "lever:acme" {
		t.Fatalf("states = %v, origins = %v", States(), Origins())
	}
	if len(Formats()) != 13 || len(SlugFormats()) != 10 {
		t.Fatalf("formats = %v, slug formats = %v", Formats(), SlugFormats())
	}
	if !IsSlugFormat(FormatPersonio) || IsSlugFormat(FormatRSS) || slices.Contains(SlugFormats(), FormatStructuredData) {
		t.Fatal("slug format membership is wrong")
	}
}

func TestDeriveSlug_Cases(t *testing.T) {
	cases := map[string]string{
		"Acme Labs":                   "acme-labs",
		"  ACME, Inc. ":               "acme-inc",
		"Café Tech":                   "caf-tech",
		"!!!":                         "",
		"":                            "",
		"x" + strings.Repeat("y", 70): "",
	}
	for organization, want := range cases {
		if got := DeriveSlug(organization); got != want {
			t.Fatalf("DeriveSlug(%q) = %q, want %q", organization, got, want)
		}
	}
}

func TestRestoreTarget_Cases(t *testing.T) {
	snapshot := Snapshot{Format: FormatLever, Reference: "acme", Origin: OriginDiscovered, State: StateActive, ChangedAt: changedAt, Health: Health{Items: 3}}
	restored, err := RestoreTarget(snapshot)
	if err != nil || restored.Snapshot() != snapshot {
		t.Fatalf("restored = %+v, error = %v", restored.Snapshot(), err)
	}
	if _, err := RestoreTarget(Snapshot{Format: FormatLever, Reference: "acme", Origin: OriginDiscovered, State: "archived"}); !errors.Is(err, ErrInvalidTargetTransition) {
		t.Fatalf("state error = %v", err)
	}
	if _, err := RestoreTarget(Snapshot{Format: "unknown", Reference: "acme", Origin: OriginDiscovered, State: StateActive}); !errors.Is(err, ErrUnknownFormat) {
		t.Fatalf("format error = %v", err)
	}
}
