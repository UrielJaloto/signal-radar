//go:build kubernetes

package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

const (
	clusterContext   = "kind-radar"
	nodePortURL      = "http://localhost:8080/auth/login"
	availabilityURL  = "http://localhost:8080/"
	probeImage       = "busybox:1.37@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"
	pollsPerSecond   = 10
	deletionWindow   = 30 * time.Second
	scaleBound       = 3 * time.Minute
	matchedRecords   = 20000
	kubectlTimeout   = 5 * time.Minute
	networkProbePort = "9443"
	kafkaForward     = "19193"
	kafkaServerName  = "kafka.radar-data.svc.cluster.local"
)

var nodePortClient = &http.Client{
	Timeout:       2 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func kubectl(t *testing.T, arguments ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), kubectlTimeout)
	defer cancel()
	output, err := exec.CommandContext(ctx, "kubectl", append([]string{"--context", clusterContext}, arguments...)...).CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

func mustKubectl(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := kubectl(t, arguments...)
	if err != nil {
		t.Fatalf("kubectl %s: %v\n%s", strings.Join(arguments, " "), err, output)
	}
	return output
}

func awaitCondition(t *testing.T, bound time.Duration, message string, condition func() bool) {
	t.Helper()
	ticks, stop := clock.NewClock().NewTicker(time.Second)
	defer stop()
	deadline := clock.NewClock().After(bound)
	for !condition() {
		select {
		case <-deadline:
			t.Fatalf("%s within %s", message, bound)
		case <-ticks:
		}
	}
}

func answersWith(address string, status int) bool {
	response, err := nodePortClient.Get(address)
	if err != nil {
		return false
	}
	_ = response.Body.Close()
	return response.StatusCode == status
}

func TestKubernetesSmoke_Deployments(t *testing.T) {
	mustKubectl(t, "-n", "radar", "wait", "--for=condition=Available", "deployment", "--all", "--timeout=120s")
}

func TestKubernetesSmoke_Readiness(t *testing.T) {
	mustKubectl(t, "-n", "radar", "wait", "--for=condition=Ready", "pod", "-l", "app.kubernetes.io/name=radar-api", "--timeout=120s")
	if !answersWith(nodePortURL, http.StatusFound) {
		t.Fatalf("GET %s through the node port did not answer 302", nodePortURL)
	}
}

func runProbePod(t *testing.T, name, label string) error {
	t.Helper()
	t.Cleanup(func() { _, _ = kubectl(t, "-n", "radar", "delete", "pod", name, "--ignore-not-found", "--wait=false") })
	overrides := fmt.Sprintf(`{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":65532,"seccompProfile":{"type":"RuntimeDefault"}},`+
		`"containers":[{"name":"%s","image":"%s","command":["nc","-z","-w","3","radar-index","%s"],`+
		`"securityContext":{"allowPrivilegeEscalation":false,"readOnlyRootFilesystem":true,"capabilities":{"drop":["ALL"]}}}]}}`, name, probeImage, networkProbePort)
	_, err := kubectl(t, "-n", "radar", "run", name, "--image", probeImage, "--restart=Never", "--labels", "app.kubernetes.io/name="+label,
		"--overrides", overrides, "--attach", "--rm=false", "--quiet", "--pod-running-timeout=2m")
	return err
}

func TestKubernetesSmoke_NetworkPolicyBlocks(t *testing.T) {
	if err := runProbePod(t, "smoke-as-ingest", "radar-ingest"); err == nil {
		t.Error("a pod labeled as radar-ingest reached radar-index")
	}
	if err := runProbePod(t, "smoke-as-api", "radar-api"); err != nil {
		t.Errorf("a pod labeled as radar-api could not reach radar-index: %v", err)
	}
}

func TestKubernetesSmoke_SurvivesPodDeletion(t *testing.T) {
	pod := mustKubectl(t, "-n", "radar", "get", "pod", "-l", "app.kubernetes.io/name=radar-api", "-o", "jsonpath={.items[0].metadata.name}")
	mustKubectl(t, "-n", "radar", "delete", "pod", pod, "--wait=false")
	ticks, stop := clock.NewClock().NewTicker(time.Second / pollsPerSecond)
	defer stop()
	deadline := clock.NewClock().After(deletionWindow)
	failures := 0
	for polls := 0; ; polls++ {
		select {
		case <-deadline:
			if failures > 0 {
				t.Fatalf("%d of %d requests failed while %s was deleted", failures, polls, pod)
			}
			return
		case <-ticks:
			if !answersWith(availabilityURL, http.StatusSeeOther) {
				failures++
			}
		}
	}
}

func replicasOf(t *testing.T, deployment string) int {
	t.Helper()
	output, err := kubectl(t, "-n", "radar", "get", "deployment", deployment, "-o", "jsonpath={.status.replicas}")
	count, parseErr := strconv.Atoi(output)
	if err != nil || parseErr != nil {
		return 0
	}
	return count
}

func readSecretValue(t *testing.T, namespace, secret, key string) string {
	t.Helper()
	encoded := mustKubectl(t, "-n", namespace, "get", "secret", secret, "-o", "jsonpath={.data."+key+"}")
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decoding %s/%s: %v", secret, key, err)
	}
	return string(decoded)
}

func forwardKafka(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	forward := exec.CommandContext(ctx, "kubectl", "--context", clusterContext, "-n", "radar-data", "port-forward", "pod/kafka-0", kafkaForward+":9093")
	if err := forward.Start(); err != nil {
		t.Fatalf("starting the kafka port-forward: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = forward.Wait()
	})
	awaitCondition(t, 30*time.Second, "kafka port-forward never listened", func() bool {
		connection, err := net.Dial("tcp", "127.0.0.1:"+kafkaForward)
		if err != nil {
			return false
		}
		_ = connection.Close()
		return true
	})
}

func newAdminClient(t *testing.T) *kgo.Client {
	t.Helper()
	authorities := x509.NewCertPool()
	authorities.AppendCertsFromPEM([]byte(readSecretValue(t, "radar-data", "kafka-tls", `ca\.crt`)))
	dialer := &tls.Dialer{Config: &tls.Config{RootCAs: authorities, ServerName: kafkaServerName, MinVersion: tls.VersionTLS12}}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaServerName+":9093"),
		kgo.Dialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, "127.0.0.1:"+kafkaForward)
		}),
		kgo.SASL(scram.Auth{User: "radar_admin", Pass: readSecretValue(t, "radar-data", "dependencies", "RADAR_KAFKA_RADAR_ADMIN_PASSWORD")}.AsSha512Mechanism()),
	)
	if err != nil {
		t.Fatalf("creating the kafka client: %v", err)
	}
	t.Cleanup(client.Close)
	return client
}

func produceMatchedRecords(t *testing.T) {
	t.Helper()
	forwardKafka(t)
	client := newAdminClient(t)
	now := timestamppb.New(clock.NewClock().Now())
	records := make([]*kgo.Record, 0, matchedRecords)
	for index := range matchedRecords {
		text := fmt.Sprintf("kubernetes smoke %d", index)
		value, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(&eventsv1.MatchedSignal{
			Version:   1,
			MatchedAt: now,
			Signal: &eventsv1.RawSignal{Version: 1, Source: "bluesky", ExternalId: text, Fingerprint: text, Language: "en", Text: text,
				AuthorHandle: "smoke", PublishedAt: now, ReceivedAt: now},
			Matches: []*eventsv1.TenantMatch{{TenantId: "00000000-0000-4000-8000-000000000000", WatchIds: []string{"00000000-0000-4000-8000-000000000001"}}},
		})
		if err != nil {
			t.Fatalf("encoding record %d: %v", index, err)
		}
		records = append(records, &kgo.Record{Topic: "signals.matched", Key: []byte(text), Value: value})
	}
	ctx, cancel := context.WithTimeout(context.Background(), kubectlTimeout)
	defer cancel()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("producing matched records: %v", err)
	}
}

func TestKubernetesSmoke_EnrichScalesOnLag(t *testing.T) {
	mustKubectl(t, "-n", "radar-data", "scale", "statefulset", "llama", "--replicas=0")
	t.Cleanup(func() { _, _ = kubectl(t, "-n", "radar-data", "scale", "statefulset", "llama", "--replicas=1") })
	produceMatchedRecords(t)
	awaitCondition(t, scaleBound, "radar-enrich never scaled above one replica", func() bool { return replicasOf(t, "radar-enrich") > 1 })
}

func TestKubernetesSmoke_ClusterExists(t *testing.T) {
	output, err := kubectl(t, "get", "nodes", "-o", "name")
	var exitError *exec.ExitError
	if errors.As(err, &exitError) || strings.Count(output, "node/") != 3 {
		t.Fatalf("cluster radar is not reachable through context %s: %v\n%s", clusterContext, err, output)
	}
}
