package ingestion

import (
	"context"
	"fmt"
)

const maximumPendingCheckpoints = 8

type pendingCheckpoint struct {
	cursor       string
	acknowledged <-chan error
}

func (r *connectorRun) checkpoint() {
	acknowledged := r.service.publisher.Checkpoint(r.service.connector.Name())
	r.pending = append(r.pending, pendingCheckpoint{cursor: r.lastCursor, acknowledged: acknowledged})
	r.sealedCursor, r.unwritten = r.lastCursor, 0
}

func (r *connectorRun) writeAcknowledged(ctx context.Context, allowedPending int) error {
	for len(r.pending) > 0 {
		isAcknowledged, err := r.readHead(ctx, len(r.pending) > allowedPending)
		if !isAcknowledged {
			return err
		}
		if err != nil {
			r.pending = nil
			return fmt.Errorf("awaiting published signals: %w", err)
		}
		if err := r.service.cursors.WriteCursor(ctx, r.service.connector.Name(), r.pending[0].cursor); err != nil {
			r.pending = nil
			return fmt.Errorf("writing cursor: %w", err)
		}
		r.writtenCursor, r.pending = r.pending[0].cursor, r.pending[1:]
	}
	return nil
}

func (r *connectorRun) readHead(ctx context.Context, allowedPending bool) (bool, error) {
	if allowedPending {
		return r.waitHead(ctx)
	}
	return r.pollHead()
}

func (r *connectorRun) pollHead() (bool, error) {
	select {
	case err := <-r.pending[0].acknowledged:
		return true, err
	default:
		return false, nil
	}
}

func (r *connectorRun) waitHead(ctx context.Context) (bool, error) {
	select {
	case err := <-r.pending[0].acknowledged:
		return true, err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}
