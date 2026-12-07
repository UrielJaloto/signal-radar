package source

import (
	"cmp"
	"encoding/json"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	workableDateLayout = "2006-01-02"
	remoteLocation     = "Remote"
)

type workableAccount struct {
	Name string         `json:"name"`
	Jobs *[]workableJob `json:"jobs"`
}

type workableJob struct {
	Title         string `json:"title"`
	Shortcode     string `json:"shortcode"`
	URL           string `json:"url"`
	City          string `json:"city"`
	State         string `json:"state"`
	Country       string `json:"country"`
	Telecommuting bool   `json:"telecommuting"`
	Description   string `json:"description"`
	PublishedOn   string `json:"published_on"`
}

func parseWorkableItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var account workableAccount
	if err := json.Unmarshal(body, &account); err != nil {
		return nil, err
	}
	if account.Jobs == nil {
		return nil, errUnexpectedDocumentShape
	}
	organization := cmp.Or(account.Name, reference)
	items := make([]ingestion.SourceItem, 0, len(*account.Jobs))
	for _, job := range *account.Jobs {
		items = append(items, job.toPosting(organization).toSourceItem())
	}
	return items, nil
}

func (job workableJob) toPosting(organization string) posting {
	return posting{
		identifier: job.Shortcode, link: job.URL, organization: organization, title: job.Title,
		location:    joinLocationParts(describeRemote(job.Telecommuting), job.City, job.State, job.Country),
		description: stripHTML(job.Description), publishedAt: parseDocumentTime(job.PublishedOn, workableDateLayout),
	}
}

func describeRemote(isRemote bool) string {
	if isRemote {
		return remoteLocation
	}
	return ""
}
