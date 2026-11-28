package state

import (
	"cmp"
	"slices"
	"sync"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
)

type watchKey struct {
	tenantID string
	watchID  string
}

type RuleStore struct {
	mutex   sync.RWMutex
	rules   map[alerting.RuleKey]alert.Rule
	byWatch map[watchKey]map[alerting.RuleKey]struct{}
}

func NewRuleStore() *RuleStore {
	return &RuleStore{rules: map[alerting.RuleKey]alert.Rule{}, byWatch: map[watchKey]map[alerting.RuleKey]struct{}{}}
}

func (s *RuleStore) ApplyRules(upserts []alert.Rule, removals []alerting.RuleKey) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, removal := range removals {
		s.removeLocked(removal)
	}
	for _, upsert := range upserts {
		key := alerting.RuleKey{TenantID: upsert.TenantID(), RuleID: upsert.ID()}
		s.removeLocked(key)
		s.rules[key] = upsert
		index := watchKey{tenantID: upsert.TenantID(), watchID: upsert.WatchID()}
		if s.byWatch[index] == nil {
			s.byWatch[index] = map[alerting.RuleKey]struct{}{}
		}
		s.byWatch[index][key] = struct{}{}
	}
}

func (s *RuleStore) ListRules(tenantID, watchID string) []alert.Rule {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	keys := s.byWatch[watchKey{tenantID: tenantID, watchID: watchID}]
	rules := make([]alert.Rule, 0, len(keys))
	for key := range keys {
		rules = append(rules, s.rules[key])
	}
	return sortRules(rules)
}

func (s *RuleStore) FindRule(key alerting.RuleKey) (alert.Rule, bool) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	rule, isFound := s.rules[key]
	return rule, isFound
}

func (s *RuleStore) RemoveRule(key alerting.RuleKey) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.removeLocked(key)
}

func (s *RuleStore) ListEnabledRules() []alert.Rule {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	rules := make([]alert.Rule, 0, len(s.rules))
	for _, rule := range s.rules {
		if rule.IsEnabled() {
			rules = append(rules, rule)
		}
	}
	return sortRules(rules)
}

func (s *RuleStore) removeLocked(key alerting.RuleKey) {
	rule, isFound := s.rules[key]
	if !isFound {
		return
	}
	delete(s.rules, key)
	index := watchKey{tenantID: rule.TenantID(), watchID: rule.WatchID()}
	delete(s.byWatch[index], key)
	if len(s.byWatch[index]) == 0 {
		delete(s.byWatch, index)
	}
}

func sortRules(rules []alert.Rule) []alert.Rule {
	slices.SortFunc(rules, func(left, right alert.Rule) int {
		return cmp.Or(cmp.Compare(left.TenantID(), right.TenantID()), cmp.Compare(left.ID(), right.ID()))
	})
	return rules
}
