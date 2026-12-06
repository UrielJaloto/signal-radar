package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type WebhookReceiver struct {
	mutex      sync.Mutex
	deliveries map[string]int
	rules      map[string]bool
}

func NewWebhookReceiver() *WebhookReceiver {
	return &WebhookReceiver{deliveries: map[string]int{}, rules: map[string]bool{}}
}

func (r *WebhookReceiver) ExpectRule(ruleID string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.rules[ruleID] = true
}

func (r *WebhookReceiver) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	var payload struct {
		RuleID string `json:"rule_id"`
		URL    string `json:"url"`
	}
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	r.mutex.Lock()
	if r.rules[payload.RuleID] {
		r.deliveries[payload.RuleID+" "+payload.URL]++
	}
	r.mutex.Unlock()
	writer.WriteHeader(http.StatusNoContent)
}

const deliveryPollInterval = 500 * time.Millisecond

func deliveryBound(drain time.Duration, expected int) time.Duration {
	return drain + time.Duration(expected)*time.Minute/hostSendsRate
}

func (r *WebhookReceiver) AwaitDeliveries(ctx context.Context, expected int, bound time.Duration) error {
	deadline, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	for {
		err := r.CheckDeliveries(expected)
		if err == nil {
			return nil
		}
		select {
		case <-deadline.Done():
			return err
		case <-time.After(deliveryPollInterval):
		}
	}
}

func (r *WebhookReceiver) CheckDeliveries(expected int) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	for pair, count := range r.deliveries {
		if count != 1 {
			return fmt.Errorf("delivery %s received %d times", pair, count)
		}
	}
	if len(r.deliveries) != expected {
		return fmt.Errorf("received %d distinct deliveries, want %d", len(r.deliveries), expected)
	}
	return nil
}
