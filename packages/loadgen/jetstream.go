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
)

type sentFrame struct {
	timeMicros int64
	payload    []byte
}

type JetstreamServer struct {
	mutex       sync.Mutex
	subscribers map[chan []byte]struct{}
	history     []sentFrame
}

func NewJetstreamServer() *JetstreamServer {
	return &JetstreamServer{subscribers: map[chan []byte]struct{}{}}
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
	for _, post := range posts {
		now := time.Now()
		s.broadcast(sentFrame{timeMicros: now.UnixMicro(), payload: encodeFrame(post, now)})
	}
	writer.WriteHeader(http.StatusNoContent)
}

func encodeFrame(post Post, now time.Time) []byte {
	record, _ := json.Marshal(map[string]any{"text": post.Text, "langs": []string{"en"}, "createdAt": now.UTC().Format(time.RFC3339Nano)})
	return fmt.Appendf(nil, `{"did":"did:plc:%s","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"%s","record":%s}}`,
		post.Author, now.UnixMicro(), post.RecordKey, record)
}

func (s *JetstreamServer) broadcast(frame sentFrame) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.history = append(s.history, frame)
	if len(s.history) >= 2*historyLimit {
		s.history = slices.Clone(s.history[len(s.history)-historyLimit:])
	}
	for subscriber := range s.subscribers {
		subscriber <- frame.payload
	}
}

func (s *JetstreamServer) replaySince(cursor int64) []sentFrame {
	first, _ := slices.BinarySearchFunc(s.history, cursor, func(frame sentFrame, target int64) int {
		return cmp.Compare(frame.timeMicros, target)
	})
	return slices.Clone(s.history[first:])
}

func (s *JetstreamServer) subscribe(writer http.ResponseWriter, request *http.Request) {
	connection, err := upgrade(writer, request)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	cursor, hasCursor := readCursor(request)
	frames := make(chan []byte, subscriberRoom)
	s.mutex.Lock()
	var missed []sentFrame
	if hasCursor {
		missed = s.replaySince(cursor)
	}
	s.subscribers[frames] = struct{}{}
	s.mutex.Unlock()
	defer s.unsubscribe(frames)
	for _, frame := range missed {
		if err := writeTextFrame(connection, frame.payload); err != nil {
			return
		}
	}
	for frame := range frames {
		if err := writeTextFrame(connection, frame); err != nil {
			return
		}
	}
}

func readCursor(request *http.Request) (int64, bool) {
	cursor, err := strconv.ParseInt(request.URL.Query().Get("cursor"), 10, 64)
	return cursor, err == nil
}

func (s *JetstreamServer) unsubscribe(frames chan []byte) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.subscribers, frames)
}

func upgrade(writer http.ResponseWriter, request *http.Request) (*bufio.ReadWriter, error) {
	key := request.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		return nil, errors.New("not a websocket handshake")
	}
	hijacker, isHijacker := writer.(http.Hijacker)
	if !isHijacker {
		return nil, errors.New("connection cannot be hijacked")
	}
	_, buffered, err := hijacker.Hijack()
	if err != nil {
		return nil, err
	}
	digest := sha1.Sum([]byte(key + websocketGUID))
	fmt.Fprintf(buffered, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(digest[:]))
	return buffered, buffered.Flush()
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
	if _, err := connection.Write(append(header, payload...)); err != nil {
		return err
	}
	return connection.Flush()
}
