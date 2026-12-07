package source

import (
	"cmp"
	"encoding/json"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	smartRecruitersPostingURL = "https://jobs.smartrecruiters.com/" + slugPlaceholder + "/" + identifierPlaceholder
	identifierPlaceholder     = "{id}"
)

type smartRecruitersPage struct {
	Content *[]smartRecruitersPosting `json:"content"`
}

type smartRecruitersPosting struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Company struct {
		Name string `json:"name"`
	} `json:"company"`
	Location struct {
		City    string `json:"city"`
		Country string `json:"country"`
		Remote  bool   `json:"remote"`
	} `json:"location"`
	ReleasedDate string `json:"releasedDate"`
}

func parseSmartRecruitersItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var page smartRecruitersPage
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, err
	}
	if page.Content == nil {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(*page.Content))
	for _, found := range *page.Content {
		items = append(items, found.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (p smartRecruitersPosting) toPosting(reference string) posting {
	return posting{
		identifier: p.ID, link: buildPostingURL(smartRecruitersPostingURL, reference, p.ID),
		organization: cmp.Or(p.Company.Name, reference), title: p.Name,
		location:    joinLocationParts(describeRemote(p.Location.Remote), p.Location.City, p.Location.Country),
		publishedAt: parseDocumentTime(p.ReleasedDate, time.RFC3339),
	}
}

func buildPostingURL(template, reference, identifier string) string {
	return strings.NewReplacer(slugPlaceholder, reference, identifierPlaceholder, identifier).Replace(template)
}
