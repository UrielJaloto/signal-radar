package main

import (
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBuildPosts_DuplicateRatio(t *testing.T) {
	posts := BuildPosts(10_000, []string{"alpha", "beta"}, rand.New(rand.NewPCG(1, 2)))
	unique := map[string]bool{}
	matching := map[string]bool{}
	for _, post := range posts {
		unique[post.URL()] = true
		if post.Term != "" {
			matching[post.URL()] = true
		}
	}
	if len(posts) != 10_000 || len(posts)-len(unique) != 100 || len(matching) != 500 {
		t.Fatalf("posts = %d, duplicates = %d, matching = %d; want 10000, 100, 500", len(posts), len(posts)-len(unique), len(matching))
	}
}

func TestPercentile_Cases(t *testing.T) {
	samples := make([]time.Duration, 0, 100)
	for value := 100; value >= 1; value-- {
		samples = append(samples, time.Duration(value)*time.Millisecond)
	}
	cases := []struct {
		percentile float64
		want       time.Duration
	}{{50, 50 * time.Millisecond}, {95, 95 * time.Millisecond}, {99, 99 * time.Millisecond}}
	for _, current := range cases {
		if got := Percentile(samples, current.percentile); got != current.want {
			t.Errorf("p%v = %s, want %s", current.percentile, got, current.want)
		}
	}
	if Percentile(nil, 99) != 0 {
		t.Error("empty sample has a percentile")
	}
}

func TestCheckIndexed_Cases(t *testing.T) {
	expected := []string{"a", "b", "c"}
	cases := []struct {
		name    string
		indexed []string
		naming  string
	}{
		{name: "missing one", indexed: []string{"a", "b"}, naming: "missing row c"},
		{name: "extra one", indexed: []string{"a", "b", "c", "c"}, naming: "duplicated row c"},
		{name: "equal", indexed: []string{"c", "a", "b"}},
	}
	for _, current := range cases {
		err := CheckIndexed(expected, current.indexed)
		if current.naming == "" && err != nil {
			t.Errorf("%s: error = %v, want nil", current.name, err)
		}
		if current.naming != "" && (err == nil || !strings.Contains(err.Error(), current.naming)) {
			t.Errorf("%s: error = %v, want one naming %q", current.name, err, current.naming)
		}
	}
}

func TestHistogramQuantile_Interpolates(t *testing.T) {
	exposition := strings.NewReader(strings.Join([]string{
		`radar_producer_latency_seconds_bucket{topic="a",le="0.1"} 50`,
		`radar_producer_latency_seconds_bucket{topic="a",le="0.2"} 100`,
		`radar_producer_latency_seconds_bucket{topic="a",le="+Inf"} 100`,
	}, "\n"))
	if got := HistogramQuantile(0.99, ParseBuckets(exposition, "radar_producer_latency_seconds")); got < 0.19 || got > 0.2 {
		t.Fatalf("p99 = %v, want about 0.198", got)
	}
}

func TestExpectIndexed_DeliveriesFollowOnlyTheFirstWatchOfTheFirstTenant(t *testing.T) {
	posts := []Post{
		{Author: "a", RecordKey: "r1", Term: "kafka"},
		{Author: "a", RecordKey: "r2", Term: "kafka"},
		{Author: "a", RecordKey: "r3", Term: "redis"},
	}
	tenants := []*Tenant{{Terms: []string{"kafka", "redis"}}, {Terms: []string{"kafka"}}}
	expectation := expectIndexed(tenants, posts)
	if expectation.Deliveries != 2 || len(expectation.PerTenant[0]) != 3 || len(expectation.PerTenant[1]) != 2 {
		t.Fatalf("expectation = %+v", expectation)
	}
}

func TestDeliveryBound_CoversTheHostSendRate(t *testing.T) {
	if bound := deliveryBound(1200); bound != drainBound+20*time.Minute {
		t.Fatalf("bound = %v", bound)
	}
}

func TestWebhookReceiver_CountsOnlyExpectedRules(t *testing.T) {
	receiver := NewWebhookReceiver()
	receiver.ExpectRule("rule-1")
	for _, body := range []string{`{"rule_id":"rule-1","url":"u1"}`, `{"rule_id":"stale","url":"u2"}`} {
		recorder := httptest.NewRecorder()
		receiver.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(body)))
		if recorder.Code != http.StatusNoContent {
			t.Fatalf("status = %d", recorder.Code)
		}
	}
	if err := receiver.CheckDeliveries(1); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestStampRun_GivesEveryRunItsOwnRecordKeys(t *testing.T) {
	first := StampRun([]Post{{Author: "a", RecordKey: "r1"}, {Author: "a", RecordKey: "r1"}}, "load1")
	second := StampRun([]Post{{Author: "a", RecordKey: "r1"}}, "load2")
	if first[0].URL() != first[1].URL() || first[0].URL() == second[0].URL() {
		t.Fatalf("first = %v, second = %v", first, second)
	}
}

func TestJetstreamServer_ReplaysFramesSinceTheCursor(t *testing.T) {
	server := NewJetstreamServer()
	for micros := int64(1); micros <= 3; micros++ {
		server.broadcast(sentFrame{timeMicros: micros * 10, payload: []byte{byte(micros)}})
	}
	missed := server.replaySince(20)
	if len(missed) != 2 || missed[0].timeMicros != 20 || missed[1].timeMicros != 30 {
		t.Fatalf("missed = %v", missed)
	}
	if replayed := server.replaySince(31); len(replayed) != 0 {
		t.Fatalf("replayed = %v", replayed)
	}
}
