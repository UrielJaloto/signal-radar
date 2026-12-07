package source

import (
	"cmp"
	"encoding/json"
	"strconv"
	"time"

	"golang.org/x/net/html"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type greenhouseBoard struct {
	Jobs *[]greenhouseJob `json:"jobs"`
}

type greenhouseJob struct {
	ID          int64  `json:"id"`
	Title       string `json:"title"`
	AbsoluteURL string `json:"absolute_url"`
	Location    struct {
		Name string `json:"name"`
	} `json:"location"`
	Content     string `json:"content"`
	CompanyName string `json:"company_name"`
	UpdatedAt   string `json:"updated_at"`
}

func parseGreenhouseItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var board greenhouseBoard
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

func (job greenhouseJob) toPosting(reference string) posting {
	return posting{
		identifier: strconv.FormatInt(job.ID, 10), link: job.AbsoluteURL, organization: cmp.Or(job.CompanyName, reference),
		title: job.Title, location: job.Location.Name, description: stripHTML(html.UnescapeString(job.Content)),
		publishedAt: parseDocumentTime(job.UpdatedAt, time.RFC3339),
	}
}
