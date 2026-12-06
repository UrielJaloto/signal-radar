package source

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

var errFrameRead = errors.New("frame read failed")

type scriptedConnection struct {
	messages  []io.Reader
	next      int
	lastRead  chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newScriptedConnection(messages []io.Reader) *scriptedConnection {
	return &scriptedConnection{messages: messages, lastRead: make(chan struct{}), closed: make(chan struct{})}
}

func (c *scriptedConnection) Reader(context.Context) (websocket.MessageType, io.Reader, error) {
	if c.next < len(c.messages) {
		message := c.messages[c.next]
		c.next++
		if c.next == len(c.messages) {
			close(c.lastRead)
		}
		return websocket.MessageText, message, nil
	}
	<-c.closed
	return 0, nil, net.ErrClosed
}

func (c *scriptedConnection) CloseNow() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func newIdleWatch(ctx context.Context) idleWatch {
	return idleWatch{ctx: ctx, activity: &atomic.Uint64{}}
}

func TestFrameReader_StopsWhenAFrameCannotBeRead(t *testing.T) {
	connection := newScriptedConnection([]io.Reader{iotest.ErrReader(errFrameRead)})
	reader := startFrameReader(newIdleWatch(t.Context()), connection)
	if _, isOpen := reader.collectBatch(); isOpen {
		t.Fatal("frames stayed open after a failed read")
	}
	reader.stop()
	if !errors.Is(reader.failure, errFrameRead) {
		t.Fatalf("failure = %v, want %v", reader.failure, errFrameRead)
	}
}

func TestFrameReader_Stop_WhileTheBufferIsFull_EndsWithTheCancellationAndReleasesEveryFrame(t *testing.T) {
	messages := make([]io.Reader, frameBuffer+1)
	for position := range messages {
		messages[position] = strings.NewReader(identityEvent)
	}
	connection := newScriptedConnection(messages)
	reader := startFrameReader(newIdleWatch(t.Context()), connection)
	<-connection.lastRead
	reader.stop()
	if !errors.Is(reader.failure, context.Canceled) {
		t.Fatalf("failure = %v, want the cancellation", reader.failure)
	}
	if remaining := len(reader.frames); remaining != 0 {
		t.Fatalf("%d frames left after stop", remaining)
	}
}

func TestDecodePosts_SplitsLargeBatchesAndKeepsTheirOrder(t *testing.T) {
	frames := make([]*bytes.Buffer, 0, 3*minimumDecodeChunk)
	wanted := make([]string, 0, cap(frames))
	for position := range cap(frames) {
		if position%3 == 1 {
			frames = append(frames, bytes.NewBufferString(deleteEvent))
			continue
		}
		key := "k" + strconv.Itoa(position)
		frames = append(frames, bytes.NewBufferString(strings.Replace(createEvent, "3l3qo2v", key, 1)))
		wanted = append(wanted, key)
	}
	posts := decodePosts(frames)
	if len(posts) != len(wanted) {
		t.Fatalf("posts = %d, want %d", len(posts), len(wanted))
	}
	for position, post := range posts {
		if !strings.HasSuffix(post.ExternalID, "/"+wanted[position]) {
			t.Fatalf("post %d = %q, want key %q", position, post.ExternalID, wanted[position])
		}
	}
}

func TestJetstreamConnector_EmitPosts_ABatchWithoutPostsResetsFailuresAndKeepsTheCursor(t *testing.T) {
	connector := newConnector([]string{"ws://unused"}, newFakeClock(), nil)
	state := &streamState{cursor: "1", failures: 2, urlFailures: 1}
	batch := []*bytes.Buffer{bytes.NewBufferString(deleteEvent), bytes.NewBufferString(identityEvent)}
	emitted := 0
	err := connector.emitPosts(t.Context(), state, batch, func(context.Context, []ingestion.SourceItem) error {
		emitted++
		return nil
	})
	if err != nil || emitted != 0 {
		t.Fatalf("error = %v, emitted = %d", err, emitted)
	}
	if state.cursor != "1" || state.failures != 0 || state.urlFailures != 0 {
		t.Fatalf("state = %+v", state)
	}
}
