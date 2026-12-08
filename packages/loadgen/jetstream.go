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
	"slices"
	"strconv"
	"sync"
	"time"
)

const (
	websocketGUID      = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	historyLimit       = 500_000
	subscriberRoom     = 128
	streamBufferBytes  = 256 << 10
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
	if err := s.broadcastPosts(posts); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func appendFrame(buffer []byte, post Post, now time.Time) ([]byte, error) {
	buffer = append(append(buffer, `{"did":"did:plc:`...), post.Author...)
	buffer = strconv.AppendInt(append(buffer, `","time_us":`...), now.UnixMicro(), 10)
	buffer = append(buffer, `,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"`...)
	buffer = append(append(buffer, post.RecordKey...), `","record":{"text":`...)
	buffer, err := jsontext.AppendQuote(buffer, post.Text)
	if err != nil {
		return nil, fmt.Errorf("quoting post %s: %w", post.RecordKey, err)
	}
	buffer = now.UTC().AppendFormat(append(buffer, `,"langs":["en"],"createdAt":"`...), time.RFC3339Nano)
	return append(buffer, `"}}}`...), nil
}

func (s *JetstreamServer) broadcastPosts(posts []Post) error {
	block := historyBlock{
		wire:  make([]byte, 0, len(posts)*frameBytesEstimate),
		times: make([]int64, len(posts)), starts: make([]int, len(posts)), ends: make([]int, len(posts)),
	}
	for position, post := range posts {
		now := time.Now()
		wire, start, err := appendFramedPost(block.wire, post, now)
		if err != nil {
			return err
		}
		block.wire = wire
		block.times[position], block.starts[position], block.ends[position] = now.UnixMicro(), start, len(block.wire)
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.rememberLocked(block)
	s.deliverLocked(block.wire)
	return nil
}

func (s *JetstreamServer) broadcast(frame sentFrame) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.broadcastLocked(frame)
}

func (s *JetstreamServer) broadcastLocked(frame sentFrame) {
	wire := appendTextFrame(nil, frame.payload)
	s.rememberLocked(historyBlock{wire: wire, times: []int64{frame.timeMicros}, starts: []int{len(wire) - len(frame.payload)}, ends: []int{len(wire)}})
	s.deliverLocked(wire)
}

func (s *JetstreamServer) rememberLocked(block historyBlock) {
	s.history.appendBlock(block)
	if s.history.len() >= 2*historyLimit {
		s.history.keepNewest(historyLimit)
	}
}

func (s *JetstreamServer) deliverLocked(wire []byte) {
	for listener := range s.subscribers {
		select {
		case listener.frames <- wire:
		case <-listener.gone:
			delete(s.subscribers, listener)
		}
	}
}

func (s *JetstreamServer) replaySince(cursor int64) []sentFrame {
	return s.history.since(cursor)
}

func (s *JetstreamServer) subscribe(writer http.ResponseWriter, request *http.Request) {
	connection, err := upgrade(writer, request)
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
	stream := frameStream{connection: connection, writer: bufio.NewWriterSize(connection, streamBufferBytes)}
	if err := stream.replay(missed); err != nil {
		return
	}
	_ = stream.forward(listener.frames)
}

type frameStream struct {
	connection net.Conn
	writer     *bufio.Writer
}

func (f frameStream) replay(missed []sentFrame) error {
	var wire []byte
	for _, frame := range missed {
		wire = appendTextFrame(wire[:0], frame.payload)
		if _, err := f.writer.Write(wire); err != nil {
			return err
		}
	}
	return f.flush()
}

func (f frameStream) forward(frames chan []byte) error {
	for wire := range frames {
		if _, err := f.writer.Write(wire); err != nil {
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
	return f.writer.Flush()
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

func upgrade(writer http.ResponseWriter, request *http.Request) (net.Conn, error) {
	key := request.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		return nil, errors.New("not a websocket handshake")
	}
	hijacker, isHijacker := writer.(http.Hijacker)
	if !isHijacker {
		return nil, errors.New("connection cannot be hijacked")
	}
	connection, buffered, err := hijacker.Hijack()
	if err != nil {
		return nil, err
	}
	digest := sha1.Sum([]byte(key + websocketGUID))
	fmt.Fprintf(buffered, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(digest[:]))
	return connection, buffered.Flush()
}

func appendFramedPost(buffer []byte, post Post, now time.Time) ([]byte, int, error) {
	headerAt := len(buffer)
	buffer = append(buffer, 0x81, 126, 0, 0)
	payloadAt := len(buffer)
	buffer, err := appendFrame(buffer, post, now)
	if err != nil {
		return nil, 0, err
	}
	length := len(buffer) - payloadAt
	if length >= 126 && length <= 0xFFFF {
		binary.BigEndian.PutUint16(buffer[headerAt+2:], uint16(length))
		return buffer, payloadAt, nil
	}
	payload := slices.Clone(buffer[payloadAt:])
	buffer = appendTextFrame(buffer[:headerAt], payload)
	return buffer, len(buffer) - length, nil
}

func appendTextFrame(buffer, payload []byte) []byte {
	buffer = append(buffer, 0x81)
	switch length := len(payload); {
	case length < 126:
		buffer = append(buffer, byte(length))
	case length <= 0xFFFF:
		buffer = binary.BigEndian.AppendUint16(append(buffer, 126), uint16(length))
	default:
		buffer = binary.BigEndian.AppendUint64(append(buffer, 127), uint64(length))
	}
	return append(buffer, payload...)
}
