package source

import (
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/net/html"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	locationSeparator  = ", "
	gupyPageDataID     = "__NEXT_DATA__"
	gupyJobURLTemplate = "https://{slug}.gupy.io/jobs/"
)

type gupyPage struct {
	Properties struct {
		PageProperties struct {
			CareerPage struct {
				Name string `json:"name"`
			} `json:"careerPage"`
			Jobs *[]gupyJob `json:"jobs"`
		} `json:"pageProps"`
	} `json:"props"`
}

type gupyJob struct {
	ID         int64  `json:"id"`
	Title      string `json:"title"`
	Department string `json:"department"`
	Workplace  struct {
		WorkplaceType string `json:"workplaceType"`
		Address       struct {
			City    string `json:"city"`
			State   string `json:"state"`
			Country string `json:"country"`
		} `json:"address"`
	} `json:"workplace"`
}

func parseGupyItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	data := extractGupyPageData(body)
	if data == nil {
		return nil, errUnexpectedDocumentShape
	}
	var page gupyPage
	if err := json.Unmarshal(data, &page); err != nil {
		return nil, err
	}
	properties := page.Properties.PageProperties
	if properties.Jobs == nil {
		return nil, errUnexpectedDocumentShape
	}
	organization := cmp.Or(properties.CareerPage.Name, reference)
	items := make([]ingestion.SourceItem, 0, len(*properties.Jobs))
	for _, job := range *properties.Jobs {
		items = append(items, job.toPosting(reference, organization).toSourceItem())
	}
	return items, nil
}

func extractGupyPageData(body []byte) []byte {
	tokenizer := html.NewTokenizer(bytes.NewReader(body))
	isInsidePageData := false
	for kind := tokenizer.Next(); kind != html.ErrorToken; kind = tokenizer.Next() {
		switch kind {
		case html.StartTagToken:
			isInsidePageData = isGupyPageDataScript(tokenizer.Token())
		case html.TextToken:
			if isInsidePageData {
				return bytes.Clone(tokenizer.Text())
			}
		case html.EndTagToken:
			isInsidePageData = false
		}
	}
	return nil
}

func isGupyPageDataScript(token html.Token) bool {
	if token.Data != "script" {
		return false
	}
	return slices.ContainsFunc(token.Attr, func(attribute html.Attribute) bool {
		return attribute.Key == "id" && attribute.Val == gupyPageDataID
	})
}

func (job gupyJob) toPosting(reference, organization string) posting {
	address := job.Workplace.Address
	return posting{
		identifier:   strconv.FormatInt(job.ID, 10),
		link:         strings.ReplaceAll(gupyJobURLTemplate, slugPlaceholder, reference) + strconv.FormatInt(job.ID, 10),
		organization: organization, title: strings.TrimSpace(job.Title),
		location:    joinLocationParts(job.Workplace.WorkplaceType, address.City, address.State, address.Country),
		description: strings.TrimSpace(job.Department),
	}
}

func joinLocationParts(parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, isBlank), locationSeparator)
}
