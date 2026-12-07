package source

import (
	"encoding/json"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type ashbyBoard struct {
	Jobs *[]ashbyJob `json:"jobs"`
}

type ashbyJob struct {
	ID               string `json:"id"`
	Title            string `json:"title"`
	Location         string `json:"location"`
	JobURL           string `json:"jobUrl"`
	DescriptionPlain string `json:"descriptionPlain"`
	PublishedAt      string `json:"publishedAt"`
}

func parseAshbyItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var board ashbyBoard
	if err := json.Unmarshal(body, &board); err != nil {
		return nil, err
	}
	if board.Jobs == nil {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(*board.Jobs))
	for _, job := range *board.Jobs {
		items = append(items, job.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (job ashbyJob) toPosting(reference string) posting {
	return posting{
		identifier: job.ID, link: job.JobURL, organization: reference, title: job.Title, location: job.Location,
		description: job.DescriptionPlain, publishedAt: parseDocumentTime(job.PublishedAt, time.RFC3339),
	}
}
