package deadletter

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"
)

var (
	from     = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	to       = from.Add(24 * time.Hour)
	errStore = errors.New("store failed")
)

type deadLetterFakes struct {
	letters      []DeadLetter
	readError    error
	batches      []int
	failOnBatch  int
	cancelOnRead context.CancelFunc
}

func (d *deadLetterFakes) ReadDeadLetters(ctx context.Context, _ DeadLetterQuery, visit func(context.Context, DeadLetter) error) error {
	if d.cancelOnRead != nil {
		d.cancelOnRead()
		return ctx.Err()
	}
	for _, letter := range d.letters {
		if err := visit(ctx, letter); err != nil {
			return err
		}
	}
	return d.readError
}

func (d *deadLetterFakes) PublishMatched(_ context.Context, matched []MatchedSignal) error {
	if d.failOnBatch == len(d.batches)+1 {
		return errStore
	}
	d.batches = append(d.batches, len(matched))
	return nil
}

func lettersInRange(count int) []DeadLetter {
	letters := make([]DeadLetter, 0, count)
	for index := range count {
		letters = append(letters, DeadLetter{
			Record:         MatchedSignal{Version: 1, Signal: RawSignal{ExternalID: strconv.Itoa(index)}},
			DeadLetteredAt: from.Add(time.Duration(index) * time.Second),
		})
	}
	return letters
}

func TestService_ReplayDeadLetters_Cases(t *testing.T) {
	outside := DeadLetter{DeadLetteredAt: to.Add(time.Minute)}
	cases := []struct {
		name        string
		letters     []DeadLetter
		input       ReplayInput
		failOnBatch int
		report      ReplayReport
		err         error
	}{
		{name: "3 records in range", letters: append(lettersInRange(3), outside), input: ReplayInput{From: from, To: to}, report: ReplayReport{Read: 3, Published: 3}},
		{name: "exactly one batch", letters: lettersInRange(100), input: ReplayInput{From: from, To: to}, report: ReplayReport{Read: 100, Published: 100}},
		{name: "from after to", input: ReplayInput{From: to, To: from}, err: ErrInvalidRange},
		{name: "8 days", input: ReplayInput{From: from, To: from.Add(8 * 24 * time.Hour)}, err: ErrInvalidRange},
		{name: "publish fails on the second batch", letters: lettersInRange(250), input: ReplayInput{From: from, To: to}, failOnBatch: 2, report: ReplayReport{Read: 200, Published: 100}, err: errStore},
		{name: "final publish fails", letters: lettersInRange(3), input: ReplayInput{From: from, To: to}, failOnBatch: 1, report: ReplayReport{Read: 3}, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := &deadLetterFakes{letters: testCase.letters, failOnBatch: testCase.failOnBatch}
			report, err := NewService(fakes, fakes).ReplayDeadLetters(context.Background(), testCase.input)
			if !errors.Is(err, testCase.err) || report != testCase.report {
				t.Fatalf("report = %+v, error = %v", report, err)
			}
		})
	}
}

func TestService_ReplayDeadLetters_Batches(t *testing.T) {
	fakes := &deadLetterFakes{letters: lettersInRange(250)}
	if _, err := NewService(fakes, fakes).ReplayDeadLetters(context.Background(), ReplayInput{From: from, To: to}); err != nil || !slices.Equal(fakes.batches, []int{100, 100, 50}) {
		t.Fatalf("batches = %v, error = %v", fakes.batches, err)
	}
}

func TestService_ReplayDeadLetters_ReadFailure(t *testing.T) {
	fakes := &deadLetterFakes{readError: errStore}
	if _, err := NewService(fakes, fakes).ReplayDeadLetters(context.Background(), ReplayInput{From: from, To: to}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_ReplayDeadLetters_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fakes := &deadLetterFakes{cancelOnRead: cancel}
	if _, err := NewService(fakes, fakes).ReplayDeadLetters(ctx, ReplayInput{From: from, To: to}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want %v", err, context.Canceled)
	}
	if _, err := NewService(fakes, fakes).ReplayDeadLetters(ctx, ReplayInput{From: from, To: to}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want %v", err, context.Canceled)
	}
}
