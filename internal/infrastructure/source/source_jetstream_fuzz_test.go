package source

import (
	"strings"
	"testing"
)

func FuzzDecodeJetstreamEvent(f *testing.F) {
	f.Add([]byte(`{"did":"did:plc:a","time_us":1,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"k","record":{"text":"hi","langs":["en"],"createdAt":"2026-01-01T00:00:00Z"}}}`))
	f.Add([]byte(`{"kind":"identity"}`))
	f.Add([]byte(`{`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, message []byte) {
		item, isPost := decodePost(message)
		if !isPost {
			return
		}
		if !strings.Contains(item.URL, item.AuthorHandle) || item.Cursor == "" {
			t.Fatalf("decodePost(%q) built an inconsistent item %+v", message, item)
		}
	})
}
