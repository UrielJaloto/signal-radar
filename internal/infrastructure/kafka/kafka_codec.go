package kafka

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	contentTypeHeader   = "content-type"
	protobufContentType = "application/x-protobuf"
)

var (
	legacyDecoding   = protojson.UnmarshalOptions{DiscardUnknown: true}
	protobufHeader   = kgo.RecordHeader{Key: contentTypeHeader, Value: []byte(protobufContentType)}
	protobufEncoding = proto.MarshalOptions{}
	protobufDecoding = proto.UnmarshalOptions{DiscardUnknown: true}
)

func encodeMessage(message proto.Message) ([]byte, error) {
	return protobufEncoding.Marshal(message)
}

func decodeMessage(record *kgo.Record, message proto.Message) error {
	if isProtobuf(record.Headers) {
		return protobufDecoding.Unmarshal(record.Value, message)
	}
	return legacyDecoding.Unmarshal(record.Value, message)
}

func isProtobuf(headers []kgo.RecordHeader) bool {
	for _, header := range headers {
		if header.Key == contentTypeHeader {
			return string(header.Value) == protobufContentType
		}
	}
	return false
}
