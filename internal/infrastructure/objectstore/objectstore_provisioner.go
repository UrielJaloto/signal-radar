package objectstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/madmin-go/v4"
	miniocredentials "github.com/minio/minio-go/v7/pkg/credentials"
)

const (
	archiveUser           = "radar_archive"
	policyAlreadyAttached = "XMinioAdminPolicyChangeAlreadyApplied"
	bucketPolicy          = `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket"],"Resource":["arn:aws:s3:::%[1]s"]},` +
		`{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::%[2]s/*"]}]}`
)

type ProvisionerSettings struct {
	EndpointURL     string
	Bucket          string
	Region          string
	RootUser        string
	RootPassword    string
	ArchivePassword string
	TLS             *tls.Config
}

type userAdmin interface {
	AddUser(ctx context.Context, accessKey, secretKey string) error
	AddCannedPolicy(ctx context.Context, policyName string, policy []byte) error
	AttachPolicy(ctx context.Context, request madmin.PolicyAssociationReq) (madmin.PolicyAssociationResp, error)
}

type bucketCreator interface {
	CreateBucket(ctx context.Context, input *s3.CreateBucketInput, options ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
}

type ObjectProvisioner struct {
	settings ProvisionerSettings
	admin    userAdmin
	buckets  bucketCreator
}

func NewObjectProvisioner(settings ProvisionerSettings) (*ObjectProvisioner, error) {
	if settings.EndpointURL == "" {
		return &ObjectProvisioner{settings: settings}, nil
	}
	endpoint, err := url.Parse(settings.EndpointURL)
	if err != nil || endpoint.Scheme != "https" {
		return nil, errors.Join(ErrInsecureEndpoint, err)
	}
	admin, err := madmin.NewWithOptions(endpoint.Host, &madmin.Options{
		Creds:     miniocredentials.NewStaticV4(settings.RootUser, settings.RootPassword, ""),
		Secure:    true,
		Transport: buildHTTPClient(settings.TLS).GetTransport(),
	})
	if err != nil {
		return nil, fmt.Errorf("creating minio admin client: %w", err)
	}
	buckets := s3.New(s3.Options{
		Region: settings.Region, HTTPClient: buildHTTPClient(settings.TLS),
		Credentials: credentials.NewStaticCredentialsProvider(settings.RootUser, settings.RootPassword, ""),
	}, func(options *s3.Options) { applyEndpoint(options, settings.EndpointURL) })
	return &ObjectProvisioner{settings: settings, admin: admin, buckets: buckets}, nil
}

func (p *ObjectProvisioner) ProvisionObjects(ctx context.Context) error {
	if p.settings.EndpointURL == "" {
		return nil
	}
	if err := p.EnsureBucket(ctx); err != nil {
		return err
	}
	if err := p.EnsureUser(ctx); err != nil {
		return err
	}
	return p.AttachPolicy(ctx)
}

func (p *ObjectProvisioner) EnsureBucket(ctx context.Context) error {
	_, err := p.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(p.settings.Bucket)})
	var owned *types.BucketAlreadyOwnedByYou
	if errors.As(err, &owned) {
		return nil
	}
	return wrapError("creating bucket "+p.settings.Bucket, err)
}

func (p *ObjectProvisioner) EnsureUser(ctx context.Context) error {
	return wrapError("creating user "+archiveUser, p.admin.AddUser(ctx, archiveUser, p.settings.ArchivePassword))
}

func (p *ObjectProvisioner) AttachPolicy(ctx context.Context) error {
	name := p.settings.Bucket + "-archive"
	if err := p.admin.AddCannedPolicy(ctx, name, buildBucketPolicy(p.settings.Bucket)); err != nil {
		return wrapError("creating policy "+name, err)
	}
	_, err := p.admin.AttachPolicy(ctx, madmin.PolicyAssociationReq{Policies: []string{name}, User: archiveUser})
	if madmin.ToErrorResponse(err).Code == policyAlreadyAttached {
		return nil
	}
	return wrapError("attaching policy "+name, err)
}

func buildBucketPolicy(bucket string) []byte {
	return fmt.Appendf(nil, bucketPolicy, bucket, bucket)
}
