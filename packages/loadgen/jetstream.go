package main

import (
	"bufio"
	"cmp"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"
)

const (
	websocketGUID  = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	historyLimit   = 500_000
	subscriberRoom = 65536
	writeTimeout   = 2 * time.Minute
)

type sentFrame struct {
	timeMicros int64
	payload    []byte
}

type JetstreamServer struct {
	mutex       sync.Mutex
	subscribers map[*subscriber]struct{}
	history     []sentFrame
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
	return serveMux
}

func (s *JetstreamServer) receivePosts(writer http.ResponseWriter, request *http.Request) {
	var posts []Post
	if err := json.NewDecoder(request.Body).Decode(&posts); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	s.broadcastPosts(posts)
	writer.WriteHeader(http.StatusNoContent)
}

type postRecord struct {
	Text      string   `json:"text"`
	Languages []string `json:"langs"`
	CreatedAt string   `json:"createdAt"`
}

func encodeFrame(post Post, now time.Time) []byte {
	record, _ := json.Marshal(postRecord{Text: post.Text, Languages: []string{"en"}, CreatedAt: now.UTC().Format(time.RFC3339Nano)})
	return fmt.Appendf(nil, `{"did":"did:plc:%s","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"%s","record":%s}}`,
		post.Author, now.UnixMicro(), post.RecordKey, record)
}

func (s *JetstreamServer) broadcastPosts(posts []Post) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, post := range posts {
		now := time.Now()
		s.broadcastLocked(sentFrame{timeMicros: now.UnixMicro(), payload: encodeFrame(post, now)})
	}
}

func (s *JetstreamServer) broadcast(frame sentFrame) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.broadcastLocked(frame)
}

func (s *JetstreamServer) broadcastLocked(frame sentFrame) {
	s.history = append(s.history, frame)
	if len(s.history) >= 2*historyLimit {
		s.history = slices.Clone(s.history[len(s.history)-historyLimit:])
	}
	for listener := range s.subscribers {
		select {
		case listener.frames <- frame.payload:
		case <-listener.gone:
			delete(s.subscribers, listener)
		}
	}
}

func (s *JetstreamServer) replaySince(cursor int64) []sentFrame {
	first, _ := slices.BinarySearchFunc(s.history, cursor, func(frame sentFrame, target int64) int {
		return cmp.Compare(frame.timeMicros, target)
	})
	return slices.Clone(s.history[first:])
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
		if err := f.write(frame.payload); err != nil {
			return err
		}
	}
	return f.buffered.Flush()
}

func (f frameStream) forward(frames chan []byte) error {
	for frame := range frames {
		if err := f.write(frame); err != nil {
			return err
		}
		if len(frames) > 0 {
			continue
		}
		if err := f.buffered.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func (f frameStream) write(payload []byte) error {
	if err := f.connection.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	return writeTextFrame(f.buffered, payload)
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
	header := []byte{0x81}
	switch length := len(payload); {
	case length < 126:
		header = append(header, byte(length))
	case length <= 0xFFFF:
		header = binary.BigEndian.AppendUint16(append(header, 126), uint16(length))
	default:
		header = binary.BigEndian.AppendUint64(append(header, 127), uint64(length))
	}
	_, err := connection.Write(append(header, payload...))
	return err
}
