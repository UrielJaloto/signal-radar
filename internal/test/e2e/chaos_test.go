//go:build integration

package e2e

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

const (
	chaosRate          = 200
	chaosOutage        = 30 * time.Second
	classifierOutage   = 60 * time.Second
	recoveryBound      = 120 * time.Second
	leaseExpiry        = 45 * time.Second
	shutdownTimeout    = 10 * time.Second
	heldClassification = 20
	kafkaContainer     = "radar-kafka-1"
	postgresContainer  = "radar-postgres-1"
)

var searchClient = &http.Client{Timeout: 15 * time.Second}

func chaosOptions() StackOptions {
	settings := map[string]map[string]string{
		"radar-enrich": {"RADAR_CLASSIFIER_TIMEOUT": "2s", "RADAR_CLASSIFIER_MAXIMUM_RETRY_AFTER": "5s", "RADAR_CLASSIFIER_QUEUE_TIMEOUT": "10s", "RADAR_CLASSIFIER_ATTEMPTS": "5"},
		"radar-api":    {"RADAR_RATE_LIMIT_RPS": "1000", "RADAR_RATE_LIMIT_BURST": "1000"},
	}
	for _, name := range executables[1:] {
		if settings[name] == nil {
			settings[name] = map[string]string{}
		}
		settings[name]["RADAR_SHUTDOWN_TIMEOUT"] = shutdownTimeout.String()
	}
	return StackOptions{Sources: "bluesky", Settings: settings}
}

type loadDriver struct {
	mutex sync.Mutex
	sent  map[string]bool
	stop  context.CancelFunc
	done  chan struct{}
}

func startLoad(stack *Stack, term string) *loadDriver {
	ctx, cancel := context.WithCancel(context.Background())
	driver := &loadDriver{sent: map[string]bool{}, stop: cancel, done: make(chan struct{})}
	ticks, stopTicks := clock.NewClock().NewTicker(time.Second / chaosRate)
	go func() {
		defer close(driver.done)
		defer stopTicks()
		for sequence := 0; ; sequence++ {
			select {
			case <-ctx.Done():
				return
			case <-ticks:
				text := fmt.Sprintf("%s load %d", term, sequence)
				stack.Jetstream.PushPost("chaosauthor", text)
				driver.record(text)
			}
		}
	}()
	return driver
}

func (d *loadDriver) record(text string) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.sent[text] = true
}

func (d *loadDriver) Stop() map[string]bool {
	d.stop()
	<-d.done
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.sent
}

func (t *Tenant) SearchAllTexts(tb testing.TB, term string) []string {
	tb.Helper()
	var texts []string
	for cursor, isFirst := "", true; isFirst || cursor != ""; isFirst = false {
		filters := url.Values{"q": {term}, "limit": {"100"}}
		if cursor != "" {
			filters.Set("cursor", cursor)
		}
		status, body := t.Call(tb, http.MethodGet, "/v1/signals?"+filters.Encode(), nil)
		if status != http.StatusOK {
			return nil
		}
		var page struct {
			Items      []SignalView `json:"items"`
			NextCursor string       `json:"next_cursor"`
		}
		decodeInto(tb, body, &page)
		for _, item := range page.Items {
			texts = append(texts, item.Text)
		}
		cursor = page.NextCursor
	}
	return texts
}

func assertExactlyOnce(t *testing.T, tenant *Tenant, term string, sent map[string]bool) {
	t.Helper()
	texts := awaitIndexedTexts(t, tenant, term, sent)
	seen := map[string]int{}
	for _, text := range texts {
		seen[text]++
	}
	for text, count := range seen {
		if count != 1 || !sent[text] {
			t.Errorf("%q indexed %d times, sent %v", text, count, sent[text])
		}
	}
	if len(seen) != len(sent) {
		t.Fatalf("indexed %d distinct posts, sent %d", len(seen), len(sent))
	}
}

func awaitIndexedTexts(t *testing.T, tenant *Tenant, term string, sent map[string]bool) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), recoveryBound)
	defer cancel()
	for {
		texts := tenant.SearchAllTexts(t, term)
		if len(texts) >= len(sent) {
			return texts
		}
		if pause(ctx, time.Second) != nil {
			t.Fatalf("indexed %d of %d sent posts within %s, missing %v", len(texts), len(sent), recoveryBound, missingTexts(texts, sent, 3))
		}
	}
}

func missingTexts(texts []string, sent map[string]bool, limit int) []string {
	indexed := map[string]bool{}
	for _, text := range texts {
		indexed[text] = true
	}
	var missing []string
	for text := range sent {
		if !indexed[text] && len(missing) < limit {
			missing = append(missing, text)
		}
	}
	return missing
}

func prepareChaos(t *testing.T, label string) (*Stack, *Tenant, string) {
	t.Helper()
	stack := newStack(t, chaosOptions())
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, label)
	tenant.CreateWatch(t, term)
	pause(testContext(t), matchPropagation)
	return stack, tenant, term
}

func outage(t *testing.T, container string, during func()) {
	t.Helper()
	changeContainer(t, container, "stop")
	restarted := false
	t.Cleanup(func() {
		if !restarted {
			changeContainer(t, container, "start")
		}
	})
	during()
	pause(testContext(t), chaosOutage)
	changeContainer(t, container, "start")
	restarted = true
}

func TestChaos_KafkaOutage(t *testing.T) {
	stack, tenant, term := prepareChaos(t, "kafka")
	load := startLoad(stack, term)
	ingest := stack.Process("radar-ingest")
	outage(t, kafkaContainer, func() {
		eventually(t, chaosOutage, "ingest stayed ready without kafka", func() bool {
			return readProbe(ingest.probe, "/readyz") == http.StatusServiceUnavailable
		})
	})
	pause(testContext(t), 10*time.Second)
	assertExactlyOnce(t, tenant, term, load.Stop())
}

func TestChaos_DatabaseOutage(t *testing.T) {
	stack, tenant, term := prepareChaos(t, "database")
	feed := dialLive(t, tenant, &net.Dialer{})
	load := startLoad(stack, term)
	outage(t, postgresContainer, func() {
		last := "no response"
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("last search during the outage: %s", last)
			}
		})
		eventually(t, chaosOutage, "search never reported the database outage", func() bool {
			request := newJSONRequest(t, http.MethodGet, "/v1/signals?q="+term, nil)
			request.Header.Set("Authorization", "ApiKey "+tenant.Key)
			response, err := searchClient.Do(request)
			if err != nil {
				last = err.Error()
				return false
			}
			_ = response.Body.Close()
			last = fmt.Sprintf("%d Retry-After=%q", response.StatusCode, response.Header.Get("Retry-After"))
			return response.StatusCode == http.StatusServiceUnavailable && response.Header.Get("Retry-After") == "5"
		})
		ctx, cancel := context.WithTimeout(context.Background(), liveBound)
		defer cancel()
		if text, err := readLiveText(ctx, feed); err != nil || !strings.Contains(text, term) {
			t.Errorf("live feed stopped during the database outage: %q %v", text, err)
		}
	})
	pause(testContext(t), 10*time.Second)
	assertExactlyOnce(t, tenant, term, load.Stop())
}

func scrapeMetric(t *testing.T, probe, name string) float64 {
	t.Helper()
	response, err := probeClient().Get("https://" + probe + "/metrics")
	if err != nil {
		return -1
	}
	defer response.Body.Close()
	total, found := 0.0, false
	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, name+" ") && !strings.HasPrefix(line, name+"{") {
			continue
		}
		fields := strings.Fields(line)
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil {
			total, found = total+value, true
		}
	}
	if !found {
		return -1
	}
	return total
}

func TestChaos_ClassifierOutage(t *testing.T) {
	stack, tenant, term := prepareChaos(t, "classifier")
	enrich := stack.Process("radar-enrich")
	load := startLoad(stack, term)
	stack.Classifier.FailFor(classifierOutage)
	state := -1.0
	eventually(t, classifierOutage, "breaker never opened", func() bool {
		state = scrapeMetric(t, enrich.probe, "radar_classifier_breaker_state")
		return state == 2
	})
	eventually(t, classifierOutage, "consumer lag never rose", func() bool {
		return scrapeMetric(t, enrich.probe, "radar_consumer_lag") > 0
	})
	pause(testContext(t), classifierOutage)
	sent := load.Stop()
	eventually(t, recoveryBound, "consumer lag never returned to 0", func() bool {
		return scrapeMetric(t, enrich.probe, "radar_consumer_lag") == 0
	})
	assertExactlyOnce(t, tenant, term, sent)
}

func TestChaos_RollingTermination(t *testing.T) {
	stack, tenant, term := prepareChaos(t, "rolling")
	load := startLoad(stack, term)
	for _, name := range executables[1:] {
		running := stack.Process(name)
		running.Signal(syscall.SIGTERM)
		code, hasExited := running.AwaitExit(shutdownTimeout + 5*time.Second)
		if !hasExited {
			running.Signal(syscall.SIGQUIT)
			running.AwaitExit(5 * time.Second)
		}
		if !hasExited || code != 0 {
			t.Errorf("%s after SIGTERM: exited=%v code=%d, want exit 0 within %s", name, hasExited, code, shutdownTimeout)
		}
		stack.Restart(t, name)
	}
	pause(testContext(t), 10*time.Second)
	assertExactlyOnce(t, tenant, term, load.Stop())
}

func TestChaos_EnrichKilledHoldingLeases(t *testing.T) {
	stack, tenant, term := prepareChaos(t, "lease")
	release := stack.Classifier.Hold()
	sent := map[string]bool{}
	for index := range heldClassification {
		text := fmt.Sprintf("%s held %d", term, index)
		stack.Jetstream.PushPost("leaseauthor", text)
		sent[text] = true
	}
	eventually(t, pipelineBound, "classifier never received the held requests", func() bool { return stack.Classifier.Pending() > 0 })
	enrich := stack.Process("radar-enrich")
	enrich.Signal(syscall.SIGKILL)
	enrich.AwaitExit(stopBound)
	release()
	stack.Classifier.ForgetCalls()
	stack.Restart(t, "radar-enrich")
	pause(testContext(t), leaseExpiry)
	assertExactlyOnce(t, tenant, term, sent)
	for text, calls := range stack.Classifier.CallsPerText(term) {
		if calls != 1 {
			t.Errorf("%q classified %d times after the restart, want 1", text, calls)
		}
	}
}
