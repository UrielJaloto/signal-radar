package source

import (
	"net/http"
	"sync"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

type targetStates struct {
	mutex      sync.Mutex
	clock      afterClock
	breakers   map[string]*resilience.Breaker
	validators map[string]documentValidators
}

type documentValidators struct {
	etag         string
	lastModified string
}

func (s *targetStates) findBreaker(reference string) *resilience.Breaker {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	breaker, isKnown := s.breakers[reference]
	if !isKnown {
		breaker = resilience.NewBreaker(documentBreakerSettings, s.clock)
		s.breakers[reference] = breaker
	}
	return breaker
}

func (s *targetStates) readValidators(reference string) documentValidators {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.validators[reference]
}

func (s *targetStates) writeValidators(reference string, response *http.Response) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.validators[reference] = documentValidators{etag: response.Header.Get("ETag"), lastModified: response.Header.Get("Last-Modified")}
}
