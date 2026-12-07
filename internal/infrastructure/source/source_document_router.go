package source

import (
	"context"
	"fmt"
	"net/http"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
)

type TargetLister interface {
	ListTargets() []target.Target
}

type DocumentRouter struct {
	connectors map[string]*DocumentConnector
	seeds      map[string][]string
	lister     TargetLister
}

func NewDocumentRouter(connectors []*DocumentConnector, seeds map[string][]string, lister TargetLister) *DocumentRouter {
	byFormat := make(map[string]*DocumentConnector, len(connectors))
	for _, connector := range connectors {
		byFormat[connector.Name()] = connector
	}
	return &DocumentRouter{connectors: byFormat, seeds: seeds, lister: lister}
}

func (r *DocumentRouter) RouteTargets(context.Context) (int, error) {
	routed := make(map[string][]string, len(r.connectors))
	for format := range r.connectors {
		routed[format] = slices.Clone(r.seeds[format])
	}
	for _, known := range r.lister.ListTargets() {
		references, isRouted := routed[known.Format()]
		if isRouted && known.State() == target.StateActive && !slices.Contains(references, known.Reference()) {
			routed[known.Format()] = append(references, known.Reference())
		}
	}
	count := 0
	for format, connector := range r.connectors {
		connector.ReplaceTargets(routed[format])
		count += len(routed[format])
	}
	return count, nil
}

func (r *DocumentRouter) Probe(ctx context.Context, candidate target.Target) (discovery.ProbeOutcome, error) {
	connector, isKnown := r.connectors[candidate.Format()]
	if !isKnown {
		return discovery.ProbeInvalid, nil
	}
	return connector.probeDocument(ctx, candidate.Reference())
}

func (c *DocumentConnector) probeDocument(ctx context.Context, reference string) (discovery.ProbeOutcome, error) {
	request, err := c.format.buildProbeRequest(ctx, reference)
	if err != nil {
		return discovery.ProbeInvalid, nil
	}
	response, body, err := fetchBody(ctx, c.client, request, c.format.bodyLimit)
	switch {
	case response == nil:
		return discovery.ProbeInvalid, wrapDocumentError(reference, err)
	case response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= http.StatusInternalServerError:
		return discovery.ProbeInvalid, wrapDocumentError(reference, fmt.Errorf("unexpected status %d", response.StatusCode))
	case err != nil:
		return discovery.ProbeInvalid, nil
	}
	if _, err := c.format.parseItems(body, reference); err != nil {
		return discovery.ProbeInvalid, nil
	}
	return discovery.ProbeValid, nil
}

func (f documentFormat) buildProbeRequest(ctx context.Context, reference string) (*http.Request, error) {
	address, err := f.buildTargetURL(reference)
	if err != nil {
		return nil, err
	}
	return http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
}
