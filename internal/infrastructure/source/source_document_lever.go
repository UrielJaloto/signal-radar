package source

import (
	"encoding/json"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type leverPosting struct {
	ID         string `json:"id"`
	Text       string `json:"text"`
	HostedURL  string `json:"hostedUrl"`
	Categories struct {
		Location string `json:"location"`
	} `json:"categories"`
	DescriptionPlain string `json:"descriptionPlain"`
	CreatedAt        int64  `json:"createdAt"`
}

func parseLeverItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var postings []leverPosting
	if err := json.Unmarshal(body, &postings); err != nil {
		return nil, err
	}
	items := make([]ingestion.SourceItem, 0, len(postings))
	for _, found := range postings {
		items = append(items, found.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (p leverPosting) toPosting(reference string) posting {
	publishedAt := time.Time{}
	if p.CreatedAt > 0 {
		publishedAt = time.UnixMilli(p.CreatedAt).UTC()
	}
	return posting{
		identifier: p.ID, link: p.HostedURL, organization: reference, title: p.Text,
		location: p.Categories.Location, description: p.DescriptionPlain, publishedAt: publishedAt,
	}
}
