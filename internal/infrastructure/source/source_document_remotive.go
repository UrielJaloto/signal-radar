package source

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	remotiveTimeLayout     = "2006-01-02T15:04:05"
	remotiveCategoryPrefix = "/remote-jobs/"
)

type remotiveBoard struct {
	Jobs *[]remotiveJob `json:"jobs"`
}

type remotiveJob struct {
	ID                        int64  `json:"id"`
	URL                       string `json:"url"`
	Title                     string `json:"title"`
	CompanyName               string `json:"company_name"`
	CandidateRequiredLocation string `json:"candidate_required_location"`
	Description               string `json:"description"`
	PublicationDate           string `json:"publication_date"`
}

func parseRemotiveItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var board remotiveBoard
	if err := json.Unmarshal(body, &board); err != nil {
		return nil, err
	}
	if board.Jobs == nil {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(*board.Jobs))
	for _, job := range *board.Jobs {
		if !job.belongsToCategory(reference) {
			continue
		}
		items = append(items, job.toPosting().toSourceItem())
	}
	return items, nil
}

func (job remotiveJob) toPosting() posting {
	return posting{
		identifier: strconv.FormatInt(job.ID, 10), link: job.URL, organization: job.CompanyName, title: job.Title,
		location: job.CandidateRequiredLocation, description: stripHTML(job.Description),
		publishedAt: parseDocumentTime(job.PublicationDate, remotiveTimeLayout, time.RFC3339),
	}
}

func (job remotiveJob) belongsToCategory(category string) bool {
	return strings.Contains(job.URL, remotiveCategoryPrefix+category+"/")
}
