package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	websocketGUID      = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	historyLimit       = 500_000
	subscriberRoom     = 65536
	writeTimeout       = 2 * time.Minute
	frameBytesEstimate = 512
)

type sentFrame struct {
	timeMicros int64
	payload    []byte
}

type JetstreamServer struct {
	mutex       sync.Mutex
	subscribers map[*subscriber]struct{}
	history     frameHistory
	plans       sync.Map
}

type subscriber struct {
	frames chan []byte
	gone   chan struct{}
}

func NewJetstreamServer() *JetstreamServer {
	return &JetstreamServer{subscribers: map[*subscriber]struct{}{}}
}

func (s *JetstreamServer) Routes() http.Handler {
	serveMux := http.NewServeMux()
	serveMux.HandleFunc("GET /subscribe", s.subscribe)
	serveMux.HandleFunc("POST /posts", s.receivePosts)
	serveMux.HandleFunc("POST /plans", s.startPlan)
	serveMux.HandleFunc("GET /plans/{run}", s.reportPlan)
	return serveMux
}

func (s *JetstreamServer) receivePosts(writer http.ResponseWriter, request *http.Request) {
	var posts []Post
	if err := json.UnmarshalRead(request.Body, &posts); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	s.broadcastPosts(posts)
	writer.WriteHeader(http.StatusNoContent)
}

func appendFrame(dst []byte, post Post, now time.Time) []byte {
	dst = append(append(dst, `{"did":"did:plc:`...), post.Author...)
	dst = strconv.AppendInt(append(dst, `","time_us":`...), now.UnixMicro(), 10)
	dst = append(dst, `,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"`...)
	dst = append(append(dst, post.RecordKey...), `","record":{"text":`...)
	dst, _ = jsontext.AppendQuote(dst, post.Text)
	dst = now.UTC().AppendFormat(append(dst, `,"langs":["en"],"createdAt":"`...), time.RFC3339Nano)
	return append(dst, `"}}}`...)
}

func (s *JetstreamServer) broadcastPosts(posts []Post) {
	encoded := make([]byte, 0, len(posts)*frameBytesEstimate)
	ends := make([]int, len(posts))
	times := make([]int64, len(posts))
	for position, post := range posts {
		now := time.Now()
		encoded = appendFrame(encoded, post, now)
		ends[position], times[position] = len(encoded), now.UnixMicro()
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	start := 0
	for position, end := range ends {
		s.broadcastLocked(sentFrame{timeMicros: times[position], payload: encoded[start:end]})
		start = end
	}
}

func (s *JetstreamServer) broadcast(frame sentFrame) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.broadcastLocked(frame)
}

func (s *JetstreamServer) broadcastLocked(frame sentFrame) {
	payload := s.history.append(frame.timeMicros, frame.payload)
	if s.history.len() >= 2*historyLimit {
		s.history.keepNewest(historyLimit)
	}
	for listener := range s.subscribers {
		select {
		case listener.frames <- payload:
		case <-listener.gone:
			delete(s.subscribers, listener)
		}
	}
}

func (s *JetstreamServer) replaySince(cursor int64) []sentFrame {
	return s.history.since(cursor)
}

func (s *JetstreamServer) subscribe(writer http.ResponseWriter, request *http.Request) {
	connection, buffered, err := upgrade(writer, request)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	cursor, hasCursor := readCursor(request)
	listener := &subscriber{frames: make(chan []byte, subscriberRoom), gone: make(chan struct{})}
	s.mutex.Lock()
	var missed []sentFrame
	if hasCursor {
		missed = s.replaySince(cursor)
	}
	s.subscribers[listener] = struct{}{}
	s.mutex.Unlock()
	defer s.unsubscribe(listener)
	defer close(listener.gone)
	defer connection.Close()
	stream := frameStream{connection: connection, buffered: buffered}
	if err := stream.replay(missed); err != nil {
		return
	}
	_ = stream.forward(listener.frames)
}

type frameStream struct {
	connection net.Conn
	buffered   *bufio.ReadWriter
}

func (f frameStream) replay(missed []sentFrame) error {
	for _, frame := range missed {
		if err := writeTextFrame(f.buffered, frame.payload); err != nil {
			return err
		}
	}
	return f.flush()
}

func (f frameStream) forward(frames chan []byte) error {
	for frame := range frames {
		if err := writeTextFrame(f.buffered, frame); err != nil {
			return err
		}
		if len(frames) > 0 {
			continue
		}
		if err := f.flush(); err != nil {
			return err
		}
	}
	return nil
}

func (f frameStream) flush() error {
	if err := f.connection.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	return f.buffered.Flush()
}

func readCursor(request *http.Request) (int64, bool) {
	cursor, err := strconv.ParseInt(request.URL.Query().Get("cursor"), 10, 64)
	return cursor, err == nil
}

func (s *JetstreamServer) unsubscribe(listener *subscriber) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.subscribers, listener)
}

func upgrade(writer http.ResponseWriter, request *http.Request) (net.Conn, *bufio.ReadWriter, error) {
	key := request.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		return nil, nil, errors.New("not a websocket handshake")
	}
	hijacker, isHijacker := writer.(http.Hijacker)
	if !isHijacker {
		return nil, nil, errors.New("connection cannot be hijacked")
	}
	connection, buffered, err := hijacker.Hijack()
	if err != nil {
		return nil, nil, err
	}
	digest := sha1.Sum([]byte(key + websocketGUID))
	fmt.Fprintf(buffered, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(digest[:]))
	return connection, buffered, buffered.Flush()
}

func writeTextFrame(connection *bufio.ReadWriter, payload []byte) error {
	var buffer [10]byte
	header := append(buffer[:0], 0x81)
	switch length := len(payload); {
	case length < 126:
		header = append(header, byte(length))
	case length <= 0xFFFF:
		header = binary.BigEndian.AppendUint16(append(header, 126), uint16(length))
	default:
		header = binary.BigEndian.AppendUint64(append(header, 127), uint64(length))
	}
	if _, err := connection.Write(header); err != nil {
		return err
	}
	_, err := connection.Write(payload)
	return err
}
