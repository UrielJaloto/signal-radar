package objectstore

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/madmin-go/v4"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
)

var (
	errStorage = errors.New("storage refused")
	batchTime  = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

type fakeUserAdmin struct {
	userError   error
	policyError error
	attachError error
}

func (a fakeUserAdmin) AddUser(context.Context, string, string) error { return a.userError }

func (a fakeUserAdmin) AddCannedPolicy(context.Context, string, []byte) error { return a.policyError }

func (a fakeUserAdmin) AttachPolicy(context.Context, madmin.PolicyAssociationReq) (madmin.PolicyAssociationResp, error) {
	return madmin.PolicyAssociationResp{}, a.attachError
}

type fakeBucketCreator struct{ err error }

func (c fakeBucketCreator) CreateBucket(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	return &s3.CreateBucketOutput{}, c.err
}

func newFakeProvisioner(admin fakeUserAdmin, bucketError error) *ObjectProvisioner {
	settings := ProvisionerSettings{EndpointURL: "https://localhost:19000", Bucket: "radar-archive"}
	return &ObjectProvisioner{settings: settings, admin: admin, buckets: fakeBucketCreator{err: bucketError}}
}

func compress(t *testing.T, body string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	_, _ = writer.Write([]byte(body))
	_ = writer.Close()
	return buffer.Bytes()
}

func TestObjectProvisioner_EmptyEndpoint(t *testing.T) {
	provisioner, err := NewObjectProvisioner(ProvisionerSettings{Bucket: "radar-archive"})
	if err != nil || provisioner.admin != nil || provisioner.buckets != nil {
		t.Fatalf("provisioner = %+v, error = %v", provisioner, err)
	}
	if err := provisioner.ProvisionObjects(context.Background()); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestNewObjectProvisioner_RefusesInsecureEndpoint(t *testing.T) {
	for _, endpoint := range []string{"http://localhost:19000", "://bad"} {
		if _, err := NewObjectProvisioner(ProvisionerSettings{EndpointURL: endpoint}); !errors.Is(err, ErrInsecureEndpoint) {
			t.Fatalf("endpoint %q: error = %v", endpoint, err)
		}
	}
	if _, err := NewObjectProvisioner(ProvisionerSettings{EndpointURL: "https://"}); err == nil {
		t.Fatal("endpoint without host accepted")
	}
}

func TestObjectProvisioner_ProvisionObjects_Errors(t *testing.T) {
	alreadyAttached := madmin.ErrorResponse{Code: policyAlreadyAttached}
	cases := map[string]*ObjectProvisioner{
		"bucket": newFakeProvisioner(fakeUserAdmin{}, errStorage),
		"user":   newFakeProvisioner(fakeUserAdmin{userError: errStorage}, nil),
		"policy": newFakeProvisioner(fakeUserAdmin{policyError: errStorage}, nil),
		"attach": newFakeProvisioner(fakeUserAdmin{attachError: errStorage}, nil),
	}
	for name, provisioner := range cases {
		if err := provisioner.ProvisionObjects(context.Background()); !errors.Is(err, errStorage) {
			t.Fatalf("%s: error = %v", name, err)
		}
	}
	owned := newFakeProvisioner(fakeUserAdmin{attachError: alreadyAttached}, &types.BucketAlreadyOwnedByYou{})
	if err := owned.ProvisionObjects(context.Background()); err != nil {
		t.Fatalf("idempotent provision error = %v", err)
	}
}

func TestBuildBucketPolicy_ScopesToBucket(t *testing.T) {
	policy := string(buildBucketPolicy("radar-archive"))
	if !strings.Contains(policy, `"arn:aws:s3:::radar-archive"`) || !strings.Contains(policy, `"arn:aws:s3:::radar-archive/*"`) || strings.Contains(policy, "s3:*") {
		t.Fatalf("policy = %s", policy)
	}
}

func TestNewStore_RefusesInsecureEndpoint(t *testing.T) {
	if _, err := NewStore(StoreSettings{EndpointURL: "http://localhost:19000"}); !errors.Is(err, ErrInsecureEndpoint) {
		t.Fatalf("error = %v", err)
	}
	if _, err := NewStore(StoreSettings{EndpointURL: "://bad"}); err == nil {
		t.Fatal("unparsable endpoint accepted")
	}
	store, err := NewStore(StoreSettings{Bucket: "radar-archive"})
	if err != nil || store.Name() != "objectstore" || store.Close(context.Background()) != nil {
		t.Fatalf("store = %+v, error = %v", store, err)
	}
}

func TestStore_Open_RefusesMissingProfile(t *testing.T) {
	t.Setenv("AWS_PROFILE", "radar-missing-profile")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/config")
	store, _ := NewStore(StoreSettings{Bucket: "radar-archive", Region: "us-east-1"})
	if err := store.Open(context.Background()); err == nil || !strings.Contains(err.Error(), "loading aws configuration") {
		t.Fatalf("error = %v", err)
	}
}

func TestEncodeBatch_RefusesUnencodableTime(t *testing.T) {
	records := []archiving.ArchivedRecord{{Offset: 3, ReceivedAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}}
	if _, err := encodeBatch(records); err == nil || !strings.Contains(err.Error(), "offset 3") {
		t.Fatalf("error = %v", err)
	}
}

func TestEncodeBatch_RoundTrip(t *testing.T) {
	records := []archiving.ArchivedRecord{
		{Partition: 2, Offset: 10, Key: []byte("k"), Value: []byte(`{"v":1}`), Headers: map[string]string{"traceparent": "00-1"}, ReceivedAt: batchTime},
		{Partition: 2, Offset: 11, Value: []byte("raw"), ReceivedAt: batchTime, IsReplayed: true},
	}
	body, err := encodeBatch(records)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := decodeBatch(bytes.NewReader(body))
	if err != nil || len(decoded) != 2 || string(decoded[0].Value) != `{"v":1}` || !decoded[1].IsReplayed || decoded[0].Headers["traceparent"] != "00-1" {
		t.Fatalf("decoded = %+v, error = %v", decoded, err)
	}
}

func TestDecodeBatch_Corrupted(t *testing.T) {
	bodies := map[string][]byte{
		"plain text": []byte("not gzip"),
		"not json":   compress(t, "hello"),
		"wrong type": compress(t, `{"offset":"ten"}`),
	}
	for name, body := range bodies {
		if _, err := decodeBatch(bytes.NewReader(body)); err == nil {
			t.Fatalf("%s decoded", name)
		}
	}
}

func TestDecodeBatch_RefusesOversizedObject(t *testing.T) {
	reader, writer := io.Pipe()
	go func() {
		compressor, _ := gzip.NewWriterLevel(writer, gzip.BestSpeed)
		block := bytes.Repeat([]byte(" "), 1<<20)
		for written := 0; written <= maxObjectBytes; written += len(block) {
			_, _ = compressor.Write(block)
		}
		_ = compressor.Close()
		_ = writer.Close()
	}()
	if _, err := decodeBatch(reader); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("error = %v", err)
	}
	_ = reader.Close()
}

func TestWrapError(t *testing.T) {
	var unavailable *resilience.UnavailableError
	for _, cause := range []error{timeoutError{}, context.DeadlineExceeded} {
		if err := wrapError("reading", cause); !errors.As(err, &unavailable) || unavailable.Dependency != "objectstore" {
			t.Fatalf("cause %v: error = %v", cause, err)
		}
	}
	if err := wrapError("reading", errStorage); errors.As(err, &unavailable) || !errors.Is(err, errStorage) {
		t.Fatalf("error = %v", err)
	}
	if wrapError("reading", nil) != nil {
		t.Fatal("nil error was wrapped")
	}
}

func TestBuildHourPrefix_UsesUTC(t *testing.T) {
	local := batchTime.In(time.FixedZone("BRT", -3*60*60))
	if prefix := buildHourPrefix(local); prefix != "raw/2026/01/02/03/" {
		t.Fatalf("prefix = %q", prefix)
	}
}
