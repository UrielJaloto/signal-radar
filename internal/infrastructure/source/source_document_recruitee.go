package source

import (
	"cmp"
	"encoding/json"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const recruiteeTimeLayout = "2006-01-02 15:04:05 MST"

type recruiteeBoard struct {
	Offers *[]recruiteeOffer `json:"offers"`
}

type recruiteeOffer struct {
	ID          int64  `json:"id"`
	Title       string `json:"title"`
	CompanyName string `json:"company_name"`
	Location    string `json:"location"`
	CareersURL  string `json:"careers_url"`
	Description string `json:"description"`
	PublishedAt string `json:"published_at"`
}

func parseRecruiteeItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var board recruiteeBoard
	if err := json.Unmarshal(body, &board); err != nil {
		return nil, err
	}
	if board.Offers == nil {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(*board.Offers))
	for _, offer := range *board.Offers {
		items = append(items, offer.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (offer recruiteeOffer) toPosting(reference string) posting {
	return posting{
		identifier: strconv.FormatInt(offer.ID, 10), link: offer.CareersURL, organization: cmp.Or(offer.CompanyName, reference),
		title: offer.Title, location: offer.Location, description: stripHTML(offer.Description),
		publishedAt: parseDocumentTime(offer.PublishedAt, recruiteeTimeLayout, time.RFC3339),
	}
}
