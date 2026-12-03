package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

type JetstreamServer struct {
	mutex       sync.Mutex
	subscribers map[chan []byte]struct{}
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
		s.broadcast(encodeFrame(post, time.Now()))
	}
	writer.WriteHeader(http.StatusNoContent)
}

func encodeFrame(post Post, now time.Time) []byte {
	record, _ := json.Marshal(map[string]any{"text": post.Text, "langs": []string{"en"}, "createdAt": now.UTC().Format(time.RFC3339Nano)})
	return fmt.Appendf(nil, `{"did":"did:plc:%s","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"%s","record":%s}}`,
		post.Author, now.UnixMicro(), post.RecordKey, record)
}

func (s *JetstreamServer) broadcast(frame []byte) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for subscriber := range s.subscribers {
		subscriber <- frame
	}
}

func (s *JetstreamServer) subscribe(writer http.ResponseWriter, request *http.Request) {
	connection, err := upgrade(writer, request)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	frames := make(chan []byte, 65536)
	s.mutex.Lock()
	s.subscribers[frames] = struct{}{}
	s.mutex.Unlock()
	defer s.unsubscribe(frames)
	for frame := range frames {
		if err := writeTextFrame(connection, frame); err != nil {
			return
		}
	}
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
