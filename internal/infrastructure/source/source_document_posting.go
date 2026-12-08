package source

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type posting struct {
	identifier   string
	link         string
	organization string
	title        string
	location     string
	description  string
	publishedAt  time.Time
}

func (p posting) toSourceItem() ingestion.SourceItem {
	return ingestion.SourceItem{
		ExternalID: p.identifier, URL: p.link, Text: p.buildText(), PublishedAt: p.publishedAt,
		Attributes: p.buildAttributes(),
	}
}

func (p posting) buildText() string {
	heading := slices.DeleteFunc([]string{p.organization, p.title, p.location}, isBlank)
	return strings.TrimSpace(strings.Join(heading, "\n") + "\n\n" + p.description)
}

func (p posting) buildAttributes() map[string]string {
	attributes := map[string]string{}
	for key, value := range map[string]string{
		signal.AttributeOrganization: p.organization, signal.AttributeTitle: p.title, signal.AttributeLocation: p.location,
	} {
		if !isBlank(value) {
			attributes[key] = truncateRunes(strings.TrimSpace(value), maximumAttributeRunes)
		}
	}
	return attributes
}

func isBlank(text string) bool {
	return strings.TrimSpace(text) == ""
}

func truncateRunes(text string, maximumRunes int) string {
	if utf8.RuneCountInString(text) <= maximumRunes {
		return text
	}
	return string([]rune(text)[:maximumRunes])
}

func parseDocumentTime(text string, layouts ...string) time.Time {
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, strings.TrimSpace(text)); err == nil {
			return parsed.UTC()
		}
	}
	return time.Time{}
}

func wrapDocumentError(reference string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("fetching %s: %w", reference, err)
}

func setHeaderIfPresent(header http.Header, name, value string) {
	if value != "" {
		header.Set(name, value)
	}
}
