package classifier

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

func startRefusingClassifier(t *testing.T, healthStatus int) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet && request.URL.Path == "/models" {
			writer.WriteHeader(healthStatus)
			return
		}
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func classifyOnce(t *testing.T, protocol, address string) error {
	t.Helper()
	settings := testResilience
	settings.Attempts = 1
	classifier := NewResilientClassifier(newTestClassifier(t, protocol, address, "k"), settings, newFakeClock())
	_, err := classifier.Classify(context.Background(), sampleRequest)
	return err
}

func TestResilientClassifier_HealthyClassifierMeansPoisonMessage(t *testing.T) {
	for _, protocol := range []string{protocolOpenAI, protocolAnthropic} {
		err := classifyOnce(t, protocol, startRefusingClassifier(t, http.StatusOK))
		var failure *enrichment.ClassificationFailure
		if !errors.As(err, &failure) || errors.Is(err, enrichment.ErrClassifierUnavailable) {
			t.Errorf("%s: error = %v, want a dead-letter failure while the classifier is healthy", protocol, err)
		}
	}
}

func TestResilientClassifier_UnhealthyClassifierMeansOutage(t *testing.T) {
	for _, protocol := range []string{protocolOpenAI, protocolAnthropic} {
		err := classifyOnce(t, protocol, startRefusingClassifier(t, http.StatusInternalServerError))
		if !errors.Is(err, enrichment.ErrClassifierUnavailable) {
			t.Errorf("%s: error = %v, want unavailable while the health probe fails", protocol, err)
		}
	}
}

func TestClassifierSettings_Probe(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	cases := map[string]string{"invalid URL": "http://[::1", "unreachable": closed.URL}
	for name, address := range cases {
		settings := ClassifierSettings{URL: address, Client: http.DefaultClient}
		if err := settings.probe(context.Background(), "/models", http.Header{}); err == nil {
			t.Errorf("%s: probe succeeded, want an error", name)
		}
	}
}
