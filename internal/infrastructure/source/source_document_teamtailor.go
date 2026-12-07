package source

import (
	"cmp"
	"encoding/xml"
	"fmt"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const rssRoot = "rss"

type teamtailorFeed struct {
	XMLName xml.Name
	Channel struct {
		Items []teamtailorItem `xml:"item"`
	} `xml:"channel"`
}

type teamtailorItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	GUID        string `xml:"guid"`
	Description string `xml:"description"`
	PublishedAt string `xml:"pubDate"`
	Location    string `xml:"location>name"`
}

func parseTeamtailorItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	var feed teamtailorFeed
	if err := xml.Unmarshal(body, &feed); err != nil {
		return nil, fmt.Errorf("decoding teamtailor feed: %w", err)
	}
	if feed.XMLName.Local != rssRoot {
		return nil, errUnexpectedDocumentShape
	}
	items := make([]ingestion.SourceItem, 0, len(feed.Channel.Items))
	for _, item := range feed.Channel.Items {
		items = append(items, item.toPosting(reference).toSourceItem())
	}
	return items, nil
}

func (item teamtailorItem) toPosting(reference string) posting {
	return posting{
		identifier: cmp.Or(item.GUID, item.Link), link: item.Link, organization: reference, title: item.Title,
		location: item.Location, description: stripHTML(item.Description),
		publishedAt: parseDocumentTime(item.PublishedAt, feedTimeLayouts...),
	}
}
