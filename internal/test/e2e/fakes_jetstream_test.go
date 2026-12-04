//go:build integration

package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

type jetstreamFrame struct {
	timeUS int64
	text   string
}

type jetstreamServer struct {
	server *httptest.Server
	mutex  sync.Mutex
	frames []jetstreamFrame
	pushed chan struct{}
}

func startJetstream(certificates certificateFiles) *jetstreamServer {
	fake := &jetstreamServer{pushed: make(chan struct{})}
	fake.server = httptest.NewUnstartedServer(http.HandlerFunc(fake.serve))
	fake.server.TLS = certificates.serverConfig()
	fake.server.StartTLS()
	return fake
}

func (f *jetstreamServer) serve(writer http.ResponseWriter, request *http.Request) {
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	defer connection.CloseNow()
	ctx := connection.CloseRead(request.Context())
	next := f.findReplayStart(request.URL.Query().Get("cursor"))
	for {
		frames, pushed := f.readFrom(next)
		for _, frame := range frames {
			if err := connection.Write(ctx, websocket.MessageText, []byte(frame.text)); err != nil {
				return
			}
		}
		next += len(frames)
		select {
		case <-ctx.Done():
			return
		case <-pushed:
		}
	}
}

func (f *jetstreamServer) findReplayStart(cursor string) int {
	position, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil {
		return 0
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	for index, frame := range f.frames {
		if frame.timeUS >= position {
			return index
		}
	}
	return len(f.frames)
}

func (f *jetstreamServer) readFrom(next int) ([]jetstreamFrame, <-chan struct{}) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.frames[next:len(f.frames):len(f.frames)], f.pushed
}

func (f *jetstreamServer) URL() string {
	return "wss://" + strings.TrimPrefix(f.server.URL, "https://")
}

func (f *jetstreamServer) PushPost(author, text string) string {
	now := clock.NewClock().Now()
	record, _ := json.Marshal(map[string]any{"text": text, "langs": []string{"en"}, "createdAt": now.UTC().Format(time.RFC3339)})
	frame := fmt.Sprintf(`{"did":"did:plc:%s","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"%d","record":%s}}`,
		author, now.UnixMicro(), now.UnixNano(), record)
	f.PushFrame(frame)
	return frame
}

func (f *jetstreamServer) PushFrame(frame string) {
	var stamp struct {
		TimeUS int64 `json:"time_us"`
	}
	_ = json.Unmarshal([]byte(frame), &stamp)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.frames = append(f.frames, jetstreamFrame{timeUS: stamp.TimeUS, text: frame})
	close(f.pushed)
	f.pushed = make(chan struct{})
}
