package state

import (
	"slices"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
)

type openBatch struct {
	records         []archiving.ArchivedRecord
	firstReceivedAt time.Time
}

type BatchStore struct {
	mutex   sync.Mutex
	batches map[int32]*openBatch
}

func NewBatchStore() *BatchStore {
	return &BatchStore{batches: map[int32]*openBatch{}}
}

func (s *BatchStore) AppendRecords(partition int32, records []archiving.ArchivedRecord) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	batch, isOpen := s.batches[partition]
	if !isOpen && len(records) > 0 {
		batch = &openBatch{firstReceivedAt: records[0].ReceivedAt}
		s.batches[partition] = batch
	}
	if batch == nil {
		return 0
	}
	batch.records = append(batch.records, records...)
	return len(batch.records)
}

func (s *BatchStore) ListDueBatches(firstBefore time.Time) []int32 {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var partitions []int32
	for partition, batch := range s.batches {
		if batch.firstReceivedAt.Before(firstBefore) {
			partitions = append(partitions, partition)
		}
	}
	slices.Sort(partitions)
	return partitions
}

func (s *BatchStore) TakeBatch(partition int32) []archiving.ArchivedRecord {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	batch, isOpen := s.batches[partition]
	if !isOpen {
		return nil
	}
	delete(s.batches, partition)
	return batch.records
}

func (s *BatchStore) DropPartitions(partitions []int32) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, partition := range partitions {
		delete(s.batches, partition)
	}
}

func (s *BatchStore) FindFirstReceivedAt(partition int32) (time.Time, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	batch, isOpen := s.batches[partition]
	if !isOpen {
		return time.Time{}, false
	}
	return batch.firstReceivedAt, true
}
