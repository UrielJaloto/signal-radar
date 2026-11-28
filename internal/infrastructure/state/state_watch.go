package state

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
)

type WatchStore struct {
	mutex   sync.RWMutex
	watches map[matching.WatchKey]watch.Watch
	matcher atomic.Pointer[match.Matcher]
}

func NewWatchStore() *WatchStore {
	return &WatchStore{watches: map[matching.WatchKey]watch.Watch{}}
}

func (s *WatchStore) ApplyWatches(upserts []watch.Watch, removals []matching.WatchKey) []watch.Watch {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, removal := range removals {
		delete(s.watches, removal)
	}
	for _, upsert := range upserts {
		s.watches[matching.WatchKey{TenantID: upsert.TenantID(), WatchID: upsert.ID()}] = upsert
	}
	watches := make([]watch.Watch, 0, len(s.watches))
	for _, stored := range s.watches {
		watches = append(watches, stored)
	}
	slices.SortFunc(watches, func(left, right watch.Watch) int {
		return cmp.Or(cmp.Compare(left.TenantID(), right.TenantID()), cmp.Compare(left.ID(), right.ID()))
	})
	return watches
}

func (s *WatchStore) ReplaceMatcher(matcher match.Matcher) {
	s.matcher.Store(&matcher)
}

func (s *WatchStore) Matcher() match.Matcher {
	if current := s.matcher.Load(); current != nil {
		return *current
	}
	return match.Matcher{}
}
