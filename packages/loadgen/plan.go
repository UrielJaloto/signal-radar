package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"time"
)

type PostPlan struct {
	Run     string    `json:"run"`
	Seed    [2]uint64 `json:"seed"`
	Signals int       `json:"signals"`
	Rate    int       `json:"rate"`
}

type PlanProgress struct {
	Emitted    int    `json:"emitted"`
	IsDone     bool   `json:"done"`
	TookMicros int64  `json:"took_micros"`
	Failure    string `json:"failure"`
}

func (p PostPlan) Posts() []Post {
	return StampRun(BuildPosts(p.Signals, buildTerms(termPool), rand.New(rand.NewPCG(p.Seed[0], p.Seed[1]))), p.Run)
}

func paceBatches(ctx context.Context, rate int, posts []Post, send func([]Post) error) error {
	started := time.Now()
	for offset := 0; offset < len(posts); offset += emitBatch {
		due := started.Add(time.Duration(float64(time.Second) * float64(offset) / float64(rate)))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due)):
		}
		if err := send(posts[offset:min(offset+emitBatch, len(posts))]); err != nil {
			return err
		}
	}
	return nil
}

func emit(ctx context.Context, client *http.Client, jetstream string, plan PostPlan) (time.Duration, error) {
	encoded, err := json.Marshal(plan)
	if err != nil {
		return 0, fmt.Errorf("encoding post plan: %w", err)
	}
	if err := postJSON(ctx, client, jetstream+"/plans", encoded); err != nil {
		return 0, fmt.Errorf("starting post plan: %w", err)
	}
	for {
		progress, err := readPlanProgress(ctx, client, jetstream+"/plans/"+plan.Run)
		switch {
		case err != nil:
			return 0, err
		case progress.Failure != "":
			return 0, fmt.Errorf("%w: %s", ErrPlanFailed, progress.Failure)
		case progress.IsDone:
			return time.Duration(progress.TookMicros) * time.Microsecond, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(counterPollInterval):
		}
	}
}

func postJSON(ctx context.Context, client *http.Client, address string, body []byte) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode/100 != 2 {
		return fmt.Errorf("status %d", response.StatusCode)
	}
	return nil
}

func readPlanProgress(ctx context.Context, client *http.Client, address string) (PlanProgress, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return PlanProgress{}, err
	}
	response, err := client.Do(request)
	if err != nil {
		return PlanProgress{}, fmt.Errorf("reading post plan: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return PlanProgress{}, fmt.Errorf("reading post plan: status %d", response.StatusCode)
	}
	var progress PlanProgress
	return progress, json.UnmarshalRead(response.Body, &progress)
}
