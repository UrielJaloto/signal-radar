package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

const classifierAnswer = `{"topics":["engineering"],"sentiment":"neutral","is_job_posting":false,"summary":"load test signal","language":"en"}`

type ClassifierServer struct {
	delay time.Duration
	pause func(time.Duration)
}

func NewClassifierServer(delay time.Duration, pause func(time.Duration)) ClassifierServer {
	return ClassifierServer{delay: delay, pause: pause}
}

func (s ClassifierServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	var body struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil || len(body.Messages) == 0 {
		http.Error(writer, "messages required", http.StatusBadRequest)
		return
	}
	s.pause(s.delay)
	encoded, err := json.Marshal(classifierAnswer)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(writer, `{"choices":[{"message":{"content":%s}}]}`, encoded)
}
