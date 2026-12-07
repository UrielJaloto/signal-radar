package source

import (
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"golang.org/x/net/html"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	structuredDataScriptType = "application/ld+json"
	invalidDocumentReason    = "invalid_document"
	telecommuteLocationType  = "TELECOMMUTE"
	identifierTitleJoiner    = "#"
)

var structuredDataTimeLayouts = []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02"}

type structuredDataParser struct {
	types []string
	clock afterClock
	drops DropRecorder
}

type structuredDataNode struct {
	Type               json.RawMessage      `json:"@type"`
	Graph              []json.RawMessage    `json:"@graph"`
	Identifier         json.RawMessage      `json:"identifier"`
	URL                string               `json:"url"`
	Title              string               `json:"title"`
	Description        string               `json:"description"`
	DatePosted         string               `json:"datePosted"`
	ValidThrough       string               `json:"validThrough"`
	HiringOrganization structuredDataEntity `json:"hiringOrganization"`
	JobLocation        json.RawMessage      `json:"jobLocation"`
	JobLocationType    string               `json:"jobLocationType"`
}

type structuredDataEntity struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

type structuredDataPlace struct {
	Address struct {
		Locality string          `json:"addressLocality"`
		Region   string          `json:"addressRegion"`
		Country  json.RawMessage `json:"addressCountry"`
	} `json:"address"`
}

func (p structuredDataParser) parse(body []byte, reference string) ([]ingestion.SourceItem, error) {
	items := []ingestion.SourceItem{}
	for _, script := range extractStructuredDataScripts(body) {
		nodes, err := flattenStructuredData(script)
		if err != nil {
			p.drops.CountDropped(target.FormatStructuredData, invalidDocumentReason)
			continue
		}
		items = p.appendWantedItems(items, nodes, reference)
	}
	return items, nil
}

func (p structuredDataParser) appendWantedItems(items []ingestion.SourceItem, nodes []structuredDataNode, reference string) []ingestion.SourceItem {
	now := p.clock.Now()
	for _, node := range nodes {
		if !node.hasAnyType(p.types) || node.hasExpired(now) {
			continue
		}
		items = append(items, node.toPosting(reference).toSourceItem())
	}
	return items
}

func extractStructuredDataScripts(body []byte) [][]byte {
	tokenizer := html.NewTokenizer(bytes.NewReader(body))
	scripts := [][]byte{}
	isInsideScript := false
	for kind := tokenizer.Next(); kind != html.ErrorToken; kind = tokenizer.Next() {
		switch kind {
		case html.StartTagToken:
			isInsideScript = isStructuredDataScript(tokenizer.Token())
		case html.TextToken:
			if isInsideScript {
				scripts = append(scripts, bytes.Clone(tokenizer.Text()))
			}
		case html.EndTagToken:
			isInsideScript = false
		}
	}
	return scripts
}

func isStructuredDataScript(token html.Token) bool {
	if token.Data != "script" {
		return false
	}
	return slices.ContainsFunc(token.Attr, func(attribute html.Attribute) bool {
		return attribute.Key == "type" && strings.EqualFold(strings.TrimSpace(attribute.Val), structuredDataScriptType)
	})
}

func flattenStructuredData(document []byte) ([]structuredDataNode, error) {
	trimmed := bytes.TrimSpace(document)
	if bytes.HasPrefix(trimmed, []byte("[")) {
		var elements []json.RawMessage
		if err := json.Unmarshal(trimmed, &elements); err != nil {
			return nil, err
		}
		return flattenStructuredDataElements(elements)
	}
	var node structuredDataNode
	if err := json.Unmarshal(trimmed, &node); err != nil {
		return nil, err
	}
	graph, err := flattenStructuredDataElements(node.Graph)
	return append([]structuredDataNode{node}, graph...), err
}

func flattenStructuredDataElements(elements []json.RawMessage) ([]structuredDataNode, error) {
	nodes := []structuredDataNode{}
	for _, element := range elements {
		flattened, err := flattenStructuredData(element)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, flattened...)
	}
	return nodes, nil
}

func (n structuredDataNode) hasAnyType(wanted []string) bool {
	types := readStrings(n.Type)
	return slices.ContainsFunc(types, func(found string) bool { return slices.Contains(wanted, found) })
}

func (n structuredDataNode) hasExpired(now time.Time) bool {
	validThrough := parseDocumentTime(n.ValidThrough, structuredDataTimeLayouts...)
	return !validThrough.IsZero() && validThrough.Before(now)
}

func (n structuredDataNode) toPosting(reference string) posting {
	link := cmp.Or(n.URL, reference)
	return posting{
		identifier: cmp.Or(readIdentifier(n.Identifier), link+identifierTitleJoiner+n.Title), link: link,
		organization: n.HiringOrganization.Name, title: n.Title, location: n.describeLocation(),
		description: stripHTML(html.UnescapeString(n.Description)), publishedAt: parseDocumentTime(n.DatePosted, structuredDataTimeLayouts...),
	}
}

func (n structuredDataNode) describeLocation() string {
	remote := ""
	if strings.EqualFold(n.JobLocationType, telecommuteLocationType) {
		remote = remoteLocation
	}
	var place structuredDataPlace
	if json.Unmarshal(firstElement(n.JobLocation), &place) != nil {
		return remote
	}
	country := readEntityName(place.Address.Country)
	return joinLocationParts(remote, place.Address.Locality, place.Address.Region, country)
}

func readStrings(raw json.RawMessage) []string {
	var single string
	if json.Unmarshal(raw, &single) == nil {
		return []string{single}
	}
	var list []string
	if json.Unmarshal(raw, &list) == nil {
		return list
	}
	return []string{}
}

func readIdentifier(raw json.RawMessage) string {
	var entity structuredDataEntity
	if json.Unmarshal(raw, &entity) == nil {
		return cmp.Or(readEntityName(entity.Value), entity.Name)
	}
	return readEntityName(raw)
}

func readEntityName(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var number json.Number
	if json.Unmarshal(raw, &number) == nil {
		return number.String()
	}
	var entity structuredDataEntity
	if json.Unmarshal(raw, &entity) == nil {
		return entity.Name
	}
	return ""
}

func firstElement(raw json.RawMessage) json.RawMessage {
	var elements []json.RawMessage
	if json.Unmarshal(raw, &elements) == nil && len(elements) > 0 {
		return elements[0]
	}
	return raw
}
