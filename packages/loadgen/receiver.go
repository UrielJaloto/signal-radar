package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
)

type WebhookReceiver struct {
	mutex      sync.Mutex
	deliveries map[string]int
}

func NewWebhookReceiver() *WebhookReceiver {
	return &WebhookReceiver{deliveries: map[string]int{}}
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
	r.deliveries[payload.RuleID+" "+payload.URL]++
	r.mutex.Unlock()
	writer.WriteHeader(http.StatusNoContent)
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
