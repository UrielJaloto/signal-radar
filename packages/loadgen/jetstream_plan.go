package main

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"sync"
	"time"
)

type playedPlan struct {
	mutex    sync.Mutex
	progress PlanProgress
}

func (s *JetstreamServer) startPlan(writer http.ResponseWriter, request *http.Request) {
	var plan PostPlan
	if err := json.UnmarshalRead(request.Body, &plan); err != nil || plan.Run == "" || plan.Rate <= 0 {
		http.Error(writer, "invalid post plan", http.StatusBadRequest)
		return
	}
	played := &playedPlan{}
	if _, isPlaying := s.plans.LoadOrStore(plan.Run, played); isPlaying {
		http.Error(writer, "post plan already started", http.StatusConflict)
		return
	}
	go s.playPlan(plan, played)
	writer.WriteHeader(http.StatusAccepted)
}

func (s *JetstreamServer) playPlan(plan PostPlan, played *playedPlan) {
	s.playPosts(plan.Posts(), plan.Rate, played)
}

func (s *JetstreamServer) playPosts(posts []Post, rate int, played *playedPlan) {
	started := time.Now()
	err := paceBatches(context.Background(), rate, posts, func(batch []Post) error {
		if err := s.broadcastPosts(batch); err != nil {
			return err
		}
		played.recordEmitted(len(batch))
		return nil
	})
	played.markDone(time.Since(started), err)
}

func (p *playedPlan) recordEmitted(emitted int) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.progress.Emitted += emitted
}

func (p *playedPlan) markDone(took time.Duration, err error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.progress.IsDone, p.progress.TookMicros = true, took.Microseconds()
	if err != nil {
		p.progress.Failure = err.Error()
	}
}

func (p *playedPlan) snapshot() PlanProgress {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.progress
}

func (s *JetstreamServer) reportPlan(writer http.ResponseWriter, request *http.Request) {
	stored, isKnown := s.plans.Load(request.PathValue("run"))
	if !isKnown {
		http.NotFound(writer, request)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	if err := json.MarshalWrite(writer, stored.(*playedPlan).snapshot()); err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
	}
}
