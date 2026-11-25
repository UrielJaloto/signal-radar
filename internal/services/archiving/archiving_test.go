package archiving

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"
)

var (
	start    = time.Date(2026, 1, 2, 7, 30, 0, 0, time.UTC)
	errStore = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "object store unavailable" }
func (unavailableError) Unavailable() bool { return true }

type archivingFakes struct {
	at           time.Time
	batches      map[int32][]ArchivedRecord
	written      []ObjectBatch
	writeError   error
	objects      map[time.Time][]string
	contents     map[string][]ArchivedRecord
	listedHours  []time.Time
	listError    error
	readError    error
	published    []ArchivedRecord
	publishError error
}

func newArchivingFakes() *archivingFakes {
	return &archivingFakes{
		at: start, batches: map[int32][]ArchivedRecord{},
		objects: map[time.Time][]string{}, contents: map[string][]ArchivedRecord{},
	}
}

func (a *archivingFakes) AppendRecords(partition int32, records []ArchivedRecord) int {
	a.batches[partition] = append(a.batches[partition], records...)
	return len(a.batches[partition])
}

func (a *archivingFakes) ListDueBatches(firstBefore time.Time) []int32 {
	due := []int32{}
	for partition, records := range a.batches {
		if len(records) > 0 && !records[0].ReceivedAt.After(firstBefore) {
			due = append(due, partition)
		}
	}
	slices.Sort(due)
	return due
}

func (a *archivingFakes) TakeBatch(partition int32) []ArchivedRecord {
	taken := a.batches[partition]
	delete(a.batches, partition)
	return taken
}

func (a *archivingFakes) DropPartitions(partitions []int32) {
	for _, partition := range partitions {
		delete(a.batches, partition)
	}
}

func (a *archivingFakes) FindFirstReceivedAt(partition int32) (time.Time, bool) {
	records := a.batches[partition]
	if len(records) == 0 {
		return time.Time{}, false
	}
	return records[0].ReceivedAt, true
}

func (a *archivingFakes) WriteBatch(_ context.Context, batch ObjectBatch) error {
	if a.writeError != nil {
		return a.writeError
	}
	a.written = append(a.written, batch)
	return nil
}

func (a *archivingFakes) ListBatches(_ context.Context, hour time.Time) ([]string, error) {
	a.listedHours = append(a.listedHours, hour)
	return a.objects[hour], a.listError
}

func (a *archivingFakes) ReadBatch(_ context.Context, key string) ([]ArchivedRecord, error) {
	if key == "corrupted" {
		return nil, ErrCorruptedObject
	}
	return slices.Clone(a.contents[key]), a.readError
}

func (a *archivingFakes) PublishRaw(_ context.Context, record ArchivedRecord) error {
	if a.publishError != nil {
		return a.publishError
	}
	a.published = append(a.published, record)
	return nil
}

func (a *archivingFakes) Now() time.Time { return a.at }

func newService(fakes *archivingFakes, maximumRecords int) *Service {
	return NewService(
		Dependencies{Batches: fakes, Writer: fakes, Reader: fakes, Publisher: fakes, Clock: fakes},
		BatchSettings{MaximumRecords: maximumRecords, FlushInterval: 5 * time.Minute},
	)
}

func record(partition int32, offset int64, receivedAt time.Time) ArchivedRecord {
	return ArchivedRecord{Partition: partition, Offset: offset, Key: []byte("k"), ReceivedAt: receivedAt}
}

func TestService_ArchiveRecords_FullAtLimit(t *testing.T) {
	fakes := newArchivingFakes()
	records := []ArchivedRecord{record(2, 10, start), record(2, 11, start), record(2, 12, start)}
	offsets, err := newService(fakes, 3).ArchiveRecords(context.Background(), ArchiveInput{Partition: 2, Records: records})
	if err != nil || len(fakes.written) != 1 || len(fakes.written[0].Records) != 3 || !maps.Equal(offsets, map[int32]int64{2: 13}) {
		t.Fatalf("offsets = %v, written = %d, error = %v", offsets, len(fakes.written), err)
	}
}

func TestService_ArchiveRecords_DueBatch(t *testing.T) {
	fakes := newArchivingFakes()
	service := newService(fakes, 100)
	_, _ = service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 1, Records: []ArchivedRecord{record(1, 5, start)}})
	fakes.at = start.Add(5*time.Minute - time.Second)
	if offsets, err := service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 1}); err != nil || len(offsets) != 0 || len(fakes.written) != 0 {
		t.Fatalf("offsets = %v, error = %v", offsets, err)
	}
	fakes.at = start.Add(5 * time.Minute)
	if offsets, err := service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 1}); err != nil || !maps.Equal(offsets, map[int32]int64{1: 6}) {
		t.Fatalf("offsets = %v, error = %v", offsets, err)
	}
}

func TestService_ArchiveRecords_SkipsReplayed(t *testing.T) {
	fakes := newArchivingFakes()
	replayed := record(1, 1, start)
	replayed.IsReplayed = true
	offsets, err := newService(fakes, 3).ArchiveRecords(context.Background(), ArchiveInput{Partition: 1, Records: []ArchivedRecord{replayed, replayed, replayed}})
	if err != nil || len(offsets) != 0 || len(fakes.batches) != 0 {
		t.Fatalf("offsets = %v, batches = %v, error = %v", offsets, fakes.batches, err)
	}
}

func TestService_ArchiveRecords_WriteFailure(t *testing.T) {
	fakes := newArchivingFakes()
	fakes.writeError = unavailableError{}
	records := []ArchivedRecord{record(2, 10, start), record(2, 11, start)}
	offsets, err := newService(fakes, 2).ArchiveRecords(context.Background(), ArchiveInput{Partition: 2, Records: records})
	var unavailable interface{ Unavailable() bool }
	if !errors.As(err, &unavailable) || offsets != nil || len(fakes.batches[2]) != 2 {
		t.Fatalf("offsets = %v, batch = %d, error = %v", offsets, len(fakes.batches[2]), err)
	}
}

func TestService_ArchiveRecords_DueWriteFailure(t *testing.T) {
	fakes := newArchivingFakes()
	fakes.batches[4] = []ArchivedRecord{record(4, 1, start.Add(-time.Hour))}
	fakes.writeError = errStore
	if _, err := newService(fakes, 100).ArchiveRecords(context.Background(), ArchiveInput{Partition: 4}); !errors.Is(err, errStore) || len(fakes.batches[4]) != 1 {
		t.Fatalf("error = %v", err)
	}
}

func TestService_ArchiveRecords_ClosesAtHourChange(t *testing.T) {
	fakes := newArchivingFakes()
	fakes.at = time.Date(2026, 1, 2, 8, 2, 0, 0, time.UTC)
	early, late := record(1, 20, time.Date(2026, 1, 2, 7, 58, 0, 0, time.UTC)), record(1, 21, fakes.at)
	service := newService(fakes, 100)
	fakes.batches[1] = []ArchivedRecord{early}
	offsets, err := service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 1, Records: []ArchivedRecord{late}})
	if err != nil || !maps.Equal(offsets, map[int32]int64{1: 21}) || len(fakes.written) != 1 || fakes.written[0].Records[0].Offset != 20 {
		t.Fatalf("offsets = %v, written = %+v, error = %v", offsets, fakes.written, err)
	}
	if len(fakes.batches[1]) != 1 || fakes.batches[1][0].Offset != 21 {
		t.Fatalf("open batch = %+v", fakes.batches[1])
	}
	fakes.batches[1] = []ArchivedRecord{early}
	fakes.writeError = errStore
	if _, err := service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 1, Records: []ArchivedRecord{late}}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_RevokePartitions_DropsBatches(t *testing.T) {
	fakes := newArchivingFakes()
	service := newService(fakes, 100)
	_, _ = service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 3, Records: []ArchivedRecord{record(3, 1, start)}})
	service.RevokePartitions([]int32{3})
	fakes.at = start.Add(time.Hour)
	if offsets, _ := service.ArchiveRecords(context.Background(), ArchiveInput{Partition: 3}); len(offsets) != 0 || len(fakes.written) != 0 {
		t.Fatalf("offsets = %v, written = %d", offsets, len(fakes.written))
	}
}

func replayFakes() *archivingFakes {
	fakes := newArchivingFakes()
	seven, eight := time.Date(2026, 1, 2, 7, 0, 0, 0, time.UTC), time.Date(2026, 1, 2, 8, 0, 0, 0, time.UTC)
	fakes.objects[seven] = []string{"a"}
	fakes.objects[eight] = []string{"b", "corrupted"}
	fakes.contents["a"] = []ArchivedRecord{
		{Key: []byte("z"), ReceivedAt: seven.Add(10 * time.Minute)},
		{Key: []byte("m"), ReceivedAt: seven.Add(40 * time.Minute), Headers: map[string]string{"traceparent": "x"}},
	}
	fakes.contents["b"] = []ArchivedRecord{{Key: []byte("a"), ReceivedAt: eight.Add(5 * time.Minute)}}
	return fakes
}

func TestService_Replay_Cases(t *testing.T) {
	seven := time.Date(2026, 1, 2, 7, 0, 0, 0, time.UTC)
	fakes := replayFakes()
	report, err := newService(fakes, 100).Replay(context.Background(), seven, seven.Add(2*time.Hour))
	if err != nil || report.Records != 3 || report.Objects != 2 || !slices.Equal(report.CorruptedObjects, []string{"corrupted"}) {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
	if string(fakes.published[0].Key) != "m" || fakes.published[0].Headers["replayed"] != "true" || fakes.published[0].Headers["traceparent"] != "x" || fakes.published[1].Headers["replayed"] != "true" {
		t.Fatalf("published = %+v", fakes.published)
	}
	fakes = replayFakes()
	report, _ = newService(fakes, 100).Replay(context.Background(), seven.Add(30*time.Minute), seven.Add(50*time.Minute))
	if report.Records != 1 || report.Skipped != 1 {
		t.Fatalf("report = %+v", report)
	}
	for _, invalid := range [][2]time.Time{{seven.Add(time.Hour), seven}, {seven, seven.Add(32 * 24 * time.Hour)}} {
		if _, err := newService(replayFakes(), 100).Replay(context.Background(), invalid[0], invalid[1]); !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("error = %v, want %v", err, ErrInvalidRange)
		}
	}
}

func TestService_Replay_ListsRangeHours(t *testing.T) {
	fakes := newArchivingFakes()
	from, to := time.Date(2026, 1, 2, 7, 30, 0, 0, time.UTC), time.Date(2026, 1, 2, 9, 10, 0, 0, time.UTC)
	if _, err := newService(fakes, 100).Replay(context.Background(), from, to); err != nil {
		t.Fatal(err)
	}
	want := []time.Time{from.Truncate(time.Hour), from.Truncate(time.Hour).Add(time.Hour), to.Truncate(time.Hour)}
	if !slices.EqualFunc(fakes.listedHours, want, time.Time.Equal) {
		t.Fatalf("hours = %v", fakes.listedHours)
	}
}

func TestService_Replay_Failures(t *testing.T) {
	seven := time.Date(2026, 1, 2, 7, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		prepare func(fakes *archivingFakes)
	}{
		{name: "list fails", prepare: func(fakes *archivingFakes) { fakes.listError = errStore }},
		{name: "read fails", prepare: func(fakes *archivingFakes) { fakes.readError = errStore }},
		{name: "publish fails", prepare: func(fakes *archivingFakes) { fakes.publishError = errStore }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := replayFakes()
			testCase.prepare(fakes)
			if _, err := newService(fakes, 100).Replay(context.Background(), seven, seven.Add(time.Hour)); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	service := newService(newArchivingFakes(), 100)
	if _, err := service.ArchiveRecords(ctx, ArchiveInput{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	if _, err := service.Replay(ctx, start, start.Add(time.Hour)); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}

func TestService_WriteBatch_EmptyPartition(t *testing.T) {
	fakes := newArchivingFakes()
	offsets := map[int32]int64{}
	if err := newService(fakes, 100).writeBatch(context.Background(), 9, offsets); err != nil || len(offsets) != 0 || len(fakes.written) != 0 {
		t.Fatalf("offsets = %v, written = %d, error = %v", offsets, len(fakes.written), err)
	}
}
