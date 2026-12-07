package source

import (
	"cmp"
	"encoding/xml"
	"fmt"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

var feedTimeLayouts = []string{time.RFC1123Z, time.RFC1123, time.RFC3339}

type feedDocument struct {
	XMLName xml.Name
	Channel struct {
		Items []rssItem `xml:"item"`
	} `xml:"channel"`
	Entries []atomEntry `xml:"entry"`
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	GUID        string `xml:"guid"`
	Author      string `xml:"author"`
	PublishedAt string `xml:"pubDate"`
}

type atomEntry struct {
	Title string `xml:"title"`
	ID    string `xml:"id"`
	Links []struct {
		Href string `xml:"href,attr"`
	} `xml:"link"`
	Summary     string `xml:"summary"`
	Content     string `xml:"content"`
	Author      string `xml:"author>name"`
	PublishedAt string `xml:"published"`
	UpdatedAt   string `xml:"updated"`
}

type feedEntry struct {
	identifier  string
	link        string
	author      string
	title       string
	body        string
	publishedAt time.Time
}

func parseFeedItems(body []byte, _ string) ([]ingestion.SourceItem, error) {
	var document feedDocument
	if err := xml.Unmarshal(body, &document); err != nil {
		return nil, fmt.Errorf("decoding feed: %w", err)
	}
	if name := document.XMLName.Local; name != "rss" && name != "feed" {
		return nil, fmt.Errorf("unexpected feed root %q", name)
	}
	items := make([]ingestion.SourceItem, 0, len(document.Channel.Items)+len(document.Entries))
	for _, item := range document.Channel.Items {
		items = append(items, item.toFeedEntry().toSourceItem())
	}
	for _, entry := range document.Entries {
		items = append(items, entry.toFeedEntry().toSourceItem())
	}
	return items, nil
}

func (item rssItem) toFeedEntry() feedEntry {
	return feedEntry{
		identifier: item.GUID, link: item.Link, author: item.Author, title: item.Title, body: item.Description,
		publishedAt: parseDocumentTime(item.PublishedAt, feedTimeLayouts...),
	}
}

func (entry atomEntry) toFeedEntry() feedEntry {
	link := ""
	if len(entry.Links) > 0 {
		link = entry.Links[0].Href
	}
	return feedEntry{
		identifier: entry.ID, link: link, author: entry.Author, title: entry.Title, body: cmp.Or(entry.Summary, entry.Content),
		publishedAt: parseDocumentTime(cmp.Or(entry.PublishedAt, entry.UpdatedAt), feedTimeLayouts...),
	}
}

func (entry feedEntry) toSourceItem() ingestion.SourceItem {
	return ingestion.SourceItem{
		ExternalID: cmp.Or(entry.identifier, entry.link), URL: entry.link, AuthorHandle: entry.author,
		Text: strings.TrimSpace(stripHTML(entry.title) + "\n\n" + stripHTML(entry.body)), PublishedAt: entry.publishedAt,
	}
}
