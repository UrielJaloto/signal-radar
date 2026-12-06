package kafka

import "sync"

type checkpoints struct {
	mutex    sync.Mutex
	bySource map[string]*epochQueue
}

type epochQueue struct {
	open   *epoch
	sealed []*epoch
}

type epoch struct {
	pending      int
	failure      error
	acknowledged chan error
}

func newCheckpoints() *checkpoints {
	return &checkpoints{bySource: map[string]*epochQueue{}}
}

func newEpoch() *epoch {
	return &epoch{acknowledged: make(chan error, 1)}
}

func (c *checkpoints) track(source string) *epoch {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	queue := c.queue(source)
	if queue.open == nil {
		queue.open = newEpoch()
	}
	queue.open.pending++
	return queue.open
}

func (c *checkpoints) settle(source string, settled *epoch, err error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	settled.pending--
	if settled.failure == nil {
		settled.failure = err
	}
	c.queue(source).release()
}

func (c *checkpoints) seal(source string) <-chan error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	queue := c.queue(source)
	sealed := queue.open
	if sealed == nil {
		sealed = newEpoch()
	}
	queue.open = nil
	queue.sealed = append(queue.sealed, sealed)
	queue.release()
	return sealed.acknowledged
}

func (c *checkpoints) queue(source string) *epochQueue {
	queue, isKnown := c.bySource[source]
	if !isKnown {
		queue = &epochQueue{}
		c.bySource[source] = queue
	}
	return queue
}

func (q *epochQueue) release() {
	for len(q.sealed) > 0 && q.sealed[0].pending == 0 {
		q.sealed[0].acknowledged <- q.sealed[0].failure
		q.sealed = q.sealed[1:]
	}
}
