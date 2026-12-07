package source

import (
	"testing"
	"time"
)

func FuzzParseFeed(f *testing.F) {
	f.Add([]byte(`<rss><channel><item><title>t</title><link>https://a.example/1</link><guid>1</guid><pubDate>Mon, 02 Jan 2006 15:04:05 GMT</pubDate></item></channel></rss>`))
	f.Add([]byte(`<feed xmlns="http://www.w3.org/2005/Atom"><entry><id>x</id><title>t</title><link href="https://a.example/x"/><updated>2026-01-01T00:00:00Z</updated></entry></feed>`))
	f.Add([]byte(`<rss><channel><item>`))
	f.Add([]byte(`<!DOCTYPE x [<!ENTITY a "aaaa">]><rss>&a;</rss>`))
	dependencies, _, _ := newDependencies(newFakeClock())
	connector := NewFeedConnector(FeedSettings{PollInterval: time.Minute}, dependencies, &memorySeen{seen: map[string]bool{}})
	f.Fuzz(func(t *testing.T, body []byte) {
		items, err := connector.decodeFeed(body)
		if err != nil && len(items) > 0 {
			t.Fatalf("decodeFeed returned %d items with error %v", len(items), err)
		}
	})
}
