package source

import (
	"cmp"
	"encoding/xml"
	"fmt"
	"strings"
	"time"

	"golang.org/x/net/html"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	personioRoot       = "workzag-jobs"
	personioPostingURL = "https://" + slugPlaceholder + ".jobs.personio.de/job/" + identifierPlaceholder
)

type personioDocument struct {
	XMLName   xml.Name
	Positions []personioPosition `xml:"position"`
}

type personioPosition struct {
	ID           string `xml:"id"`
	Subcompany   string `xml:"subcompany"`
	Office       string `xml:"office"`
	Name         string `xml:"name"`
	CreatedAt    string `xml:"createdAt"`
	Descriptions []struct {
		Value string `xml:"value"`
	} `xml:"jobDescriptions>jobDescription"`
}

func parsePersonioItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var document personioDocument
	if err := xml.Unmarshal(body, &document); err != nil {
		return nil, fmt.Errorf("decoding personio document: %w", err)
	}
	if document.XMLName.Local != personioRoot {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(document.Positions))
	for _, position := range document.Positions {
		items = append(items, position.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (p personioPosition) toPosting(reference string) posting {
	return posting{
		identifier: p.ID, link: buildPostingURL(personioPostingURL, reference, p.ID), organization: cmp.Or(p.Subcompany, reference),
		title: p.Name, location: p.Office, description: p.joinDescriptions(),
		publishedAt: parseDocumentTime(p.CreatedAt, time.RFC3339),
	}
}

func (p personioPosition) joinDescriptions() string {
	parts := make([]string, 0, len(p.Descriptions))
	for _, description := range p.Descriptions {
		parts = append(parts, stripHTML(html.UnescapeString(description.Value)))
	}
	return strings.Join(parts, "\n")
}
