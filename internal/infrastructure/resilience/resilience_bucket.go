package resilience

import (
	"sync"
	"time"
)

type TokenBucket struct {
	rate     float64
	burst    float64
	clock    nowReader
	mutex    sync.Mutex
	tokens   float64
	refilled time.Time
}

func NewTokenBucket(rate float64, burst int, clock nowReader) *TokenBucket {
	return &TokenBucket{rate: rate, burst: float64(burst), clock: clock, tokens: float64(burst), refilled: clock.Now()}
}

func (b *TokenBucket) TakeToken() (bool, time.Duration) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	now := b.clock.Now()
	b.tokens = min(b.burst, b.tokens+now.Sub(b.refilled).Seconds()*b.rate)
	b.refilled = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
}
