package source

import (
	"cmp"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const locationSeparator = ", "

type gupyBoard struct {
	Data *[]gupyJob `json:"data"`
}

type gupyJob struct {
	ID             int64  `json:"id"`
	Name           string `json:"name"`
	CareerPageName string `json:"careerPageName"`
	JobURL         string `json:"jobUrl"`
	City           string `json:"city"`
	State          string `json:"state"`
	Country        string `json:"country"`
	WorkplaceType  string `json:"workplaceType"`
	Description    string `json:"description"`
	PublishedDate  string `json:"publishedDate"`
}

func parseGupyItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var board gupyBoard
	if err := json.Unmarshal(body, &board); err != nil {
		return nil, err
	}
	if board.Data == nil {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(*board.Data))
	for _, job := range *board.Data {
		items = append(items, job.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (job gupyJob) toPosting(reference string) posting {
	return posting{
		identifier: strconv.FormatInt(job.ID, 10), link: job.JobURL, organization: cmp.Or(job.CareerPageName, reference),
		title: job.Name, location: joinLocationParts(job.WorkplaceType, job.City, job.State, job.Country),
		description: stripHTML(job.Description), publishedAt: parseDocumentTime(job.PublishedDate, time.RFC3339),
	}
}

func joinLocationParts(parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, isBlank), locationSeparator)
}
