package archiving

import "time"

type ArchivedRecord struct {
	Partition  int32
	Offset     int64
	Key        []byte
	Value      []byte
	Headers    map[string]string
	ReceivedAt time.Time
	IsReplayed bool
}

type ArchiveInput struct {
	Partition int32
	Records   []ArchivedRecord
}

type ObjectBatch struct {
	Partition int32
	Records   []ArchivedRecord
}

type ReplayReport struct {
	Objects          int
	Records          int
	Skipped          int
	CorruptedObjects []string
}

type replayRange struct {
	from time.Time
	to   time.Time
}

func (r replayRange) contains(at time.Time) bool {
	return !at.Before(r.from) && !at.After(r.to)
}
