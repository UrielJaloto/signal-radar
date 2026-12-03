package classifier

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
)

func (s ClassifierSettings) postJSON(ctx context.Context, path string, headers http.Header, payload any) ([]byte, error) {
	body, encodeError := json.Marshal(payload)
	request, requestError := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+path, bytes.NewReader(body))
	if err := errors.Join(encodeError, requestError); err != nil {
		return nil, fmt.Errorf("building classifier request: %w", err)
	}
	request.Header = headers
	request.Header.Set("Content-Type", "application/json")
	response, err := s.Client.Do(request)
	if err != nil {
		return nil, &CallError{Cause: err}
	}
	retryAfter := parseRetryAfter(response.Header.Get("Retry-After"))
	answer, err := httpclient.ReadBody(response, responseBodyLimit)
	if err != nil {
		return nil, &CallError{Cause: err}
	}
	if response.StatusCode != http.StatusOK {
		return nil, &CallError{Status: response.StatusCode, RetryAfter: retryAfter, Cause: errors.New(http.StatusText(response.StatusCode))}
	}
	return answer, nil
}

func (s ClassifierSettings) probe(ctx context.Context, path string, headers http.Header) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL+path, nil)
	if err != nil {
		return fmt.Errorf("building classifier probe: %w", err)
	}
	request.Header = headers
	response, err := s.Client.Do(request)
	if err != nil {
		return &CallError{Cause: err}
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return &CallError{Status: response.StatusCode, Cause: errors.New(http.StatusText(response.StatusCode))}
	}
	return nil
}

func parseRetryAfter(value string) time.Duration {
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds < 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}
