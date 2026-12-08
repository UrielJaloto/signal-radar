package redis

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

const (
	classificationKeyPrefix = "radar:classification:"
	classificationLifetime  = 7 * 24 * time.Hour
	leaseTokenBytes         = 16
	claimedReply            = "claimed"
	busyReply               = "busy"
)

type ClassificationCache struct {
	client        *goredis.Client
	claimScript   *goredis.Script
	storeScript   *goredis.Script
	releaseScript *goredis.Script
	random        io.Reader
}

type classificationRecord struct {
	Topics       []string  `json:"topics"`
	Sentiment    string    `json:"sentiment"`
	IsJobPosting bool      `json:"is_job_posting"`
	Summary      string    `json:"summary"`
	Language     string    `json:"language"`
	Classifier   string    `json:"classifier"`
	ClassifiedAt time.Time `json:"classified_at"`
}

func NewClassificationCache(connection *Connection, random io.Reader) ClassificationCache {
	return ClassificationCache{
		client: connection.client, claimScript: connection.scripts["classification_claim.lua"],
		storeScript: connection.scripts["classification_store.lua"], releaseScript: connection.scripts["classification_release.lua"], random: random,
	}
}

func (c ClassificationCache) ClaimClassification(ctx context.Context, contentKey string, lease time.Duration) (enrichment.Claim, error) {
	token := make([]byte, leaseTokenBytes)
	if _, err := io.ReadFull(c.random, token); err != nil {
		return enrichment.Claim{}, fmt.Errorf("reading lease token: %w", err)
	}
	keys := []string{classificationKeyPrefix + contentKey}
	reply, err := c.claimScript.Run(ctx, c.client, keys, hex.EncodeToString(token), lease.Milliseconds()).StringSlice()
	if err != nil {
		return enrichment.Claim{}, wrapError("claiming classification", err)
	}
	switch reply[0] {
	case claimedReply:
		return enrichment.Claim{LeaseToken: reply[1]}, nil
	case busyReply:
		return enrichment.Claim{}, enrichment.ErrClassificationInProgress
	}
	var record classificationRecord
	if err := json.Unmarshal([]byte(reply[1]), &record); err != nil {
		return enrichment.Claim{}, fmt.Errorf("decoding cached classification: %w", err)
	}
	return enrichment.Claim{IsCached: true, Classification: record.buildResponse()}, nil
}

func (c ClassificationCache) StoreClassification(ctx context.Context, contentKey, leaseToken string, result enrichment.ClassificationResponse) error {
	encoded, err := json.Marshal(buildClassificationRecord(result))
	if err != nil {
		return err
	}
	keys := []string{classificationKeyPrefix + contentKey}
	stored, err := c.storeScript.Run(ctx, c.client, keys, leaseToken, encoded, int64(classificationLifetime.Seconds())).Int()
	if err != nil {
		return wrapError("storing classification", err)
	}
	if stored == 0 {
		return enrichment.ErrLeaseLost
	}
	return nil
}

func (c ClassificationCache) ReleaseClaim(ctx context.Context, contentKey, leaseToken string) error {
	err := c.releaseScript.Run(ctx, c.client, []string{classificationKeyPrefix + contentKey}, leaseToken).Err()
	return wrapError("releasing classification claim", err)
}

func buildClassificationRecord(result enrichment.ClassificationResponse) classificationRecord {
	return classificationRecord{
		Topics: result.Topics, Sentiment: result.Sentiment, IsJobPosting: result.IsJobPosting, Summary: result.Summary,
		Language: result.Language, Classifier: result.Classifier, ClassifiedAt: result.ClassifiedAt,
	}
}

func (r classificationRecord) buildResponse() enrichment.ClassificationResponse {
	return enrichment.ClassificationResponse{
		Topics: r.Topics, Sentiment: r.Sentiment, IsJobPosting: r.IsJobPosting, Summary: r.Summary,
		Language: r.Language, Classifier: r.Classifier, ClassifiedAt: r.ClassifiedAt,
	}
}
