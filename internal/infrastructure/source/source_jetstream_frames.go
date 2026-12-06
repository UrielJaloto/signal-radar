package source

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	initialFrameBytes  = 1024
	frameBuffer        = 16384
	maximumFrameBatch  = 8192
	minimumDecodeChunk = 128
)

var framePool = sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 0, initialFrameBytes)) }}

type frameReader struct {
	frames      chan *bytes.Buffer
	failure     error
	cancel      context.CancelFunc
	stopClosing func() bool
	group       sync.WaitGroup
}

func startFrameReader(watch idleWatch, connection websocketConnection) *frameReader {
	readContext, cancel := context.WithCancel(watch.ctx)
	reader := &frameReader{frames: make(chan *bytes.Buffer, frameBuffer), cancel: cancel}
	reader.stopClosing = context.AfterFunc(readContext, func() { _ = connection.CloseNow() })
	reader.group.Go(func() { reader.readFrames(readContext, watch, connection) })
	return reader
}

func (r *frameReader) readFrames(ctx context.Context, watch idleWatch, connection websocketConnection) {
	defer close(r.frames)
	for {
		frame, err := readFrame(connection)
		if err != nil {
			r.failure = fmt.Errorf("reading jetstream: %w", err)
			return
		}
		watch.recordActivity()
		select {
		case r.frames <- frame:
		case <-ctx.Done():
			r.failure = fmt.Errorf("reading jetstream: %w", ctx.Err())
			return
		}
	}
}

func readFrame(connection websocketConnection) (*bytes.Buffer, error) {
	_, message, err := connection.Reader(context.Background())
	if err != nil {
		return nil, err
	}
	frame := framePool.Get().(*bytes.Buffer)
	frame.Reset()
	if _, err := frame.ReadFrom(message); err != nil {
		framePool.Put(frame)
		return nil, err
	}
	return frame, nil
}

func (r *frameReader) collectBatch() ([]*bytes.Buffer, bool) {
	first, isOpen := <-r.frames
	if !isOpen {
		return nil, false
	}
	batch := []*bytes.Buffer{first}
	for len(batch) < maximumFrameBatch {
		select {
		case frame, isOpen := <-r.frames:
			if !isOpen {
				return batch, false
			}
			batch = append(batch, frame)
		default:
			return batch, true
		}
	}
	return batch, true
}

func (r *frameReader) stop() {
	r.cancel()
	r.group.Wait()
	r.stopClosing()
	for frame := range r.frames {
		framePool.Put(frame)
	}
}

func decodePosts(frames []*bytes.Buffer) []ingestion.SourceItem {
	if len(frames) <= minimumDecodeChunk {
		return decodeChunk(frames)
	}
	chunkSize := max(minimumDecodeChunk, (len(frames)+runtime.GOMAXPROCS(0)-1)/runtime.GOMAXPROCS(0))
	decoded := make([][]ingestion.SourceItem, (len(frames)+chunkSize-1)/chunkSize)
	var group sync.WaitGroup
	for position := range decoded {
		chunk := frames[position*chunkSize : min((position+1)*chunkSize, len(frames))]
		group.Go(func() { decoded[position] = decodeChunk(chunk) })
	}
	group.Wait()
	posts := make([]ingestion.SourceItem, 0, len(frames))
	for _, chunk := range decoded {
		posts = append(posts, chunk...)
	}
	return posts
}

func decodeChunk(frames []*bytes.Buffer) []ingestion.SourceItem {
	posts := make([]ingestion.SourceItem, 0, len(frames))
	for _, frame := range frames {
		if post, isPost := decodePost(frame.Bytes()); isPost {
			posts = append(posts, post)
		}
		framePool.Put(frame)
	}
	return posts
}
