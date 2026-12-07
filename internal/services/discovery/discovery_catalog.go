package discovery

import (
	"sync"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

type TargetChange struct {
	Key       string
	Target    target.Target
	IsDeleted bool
}

type TargetCatalog struct {
	mutex   sync.RWMutex
	targets map[string]target.Target
}

func NewTargetCatalog() *TargetCatalog {
	return &TargetCatalog{targets: map[string]target.Target{}}
}

func (c *TargetCatalog) ApplyTargetChanges(changes []TargetChange) int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for _, change := range changes {
		if change.IsDeleted {
			delete(c.targets, change.Key)
			continue
		}
		c.targets[change.Key] = change.Target
	}
	return len(changes)
}

func (c *TargetCatalog) IsKnown(key string) bool {
	_, isKnown := c.FindTarget(key)
	return isKnown
}

func (c *TargetCatalog) FindTarget(key string) (target.Target, bool) {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	found, isKnown := c.targets[key]
	return found, isKnown
}

func (c *TargetCatalog) ListTargets() []target.Target {
	c.mutex.RLock()
	listed := make([]target.Target, 0, len(c.targets))
	for _, known := range c.targets {
		listed = append(listed, known)
	}
	c.mutex.RUnlock()
	sortTargets(listed)
	return listed
}
