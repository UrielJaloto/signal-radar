package consumer

import (
	"errors"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
)

func TestDecodeRawSignal_ReadsProtobufAndLegacyJSONRecords(t *testing.T) {
	binary, err := proto.Marshal(&eventsv1.RawSignal{Version: 1, Source: "bluesky", ExternalId: "e-1", Fingerprint: "fp-1", Text: "hello"})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	records := map[string]Record{
		"protobuf":    {Value: binary, Headers: map[string]string{contentTypeHeader: protobufContentType}},
		"legacy json": {Value: []byte(rawSignalJSON), Headers: map[string]string{}},
	}
	for name, record := range records {
		decoded, err := decodeRawSignal(record)
		if err != nil || decoded.ExternalID != "e-1" || decoded.Fingerprint != "fp-1" || decoded.Text != "hello" {
			t.Fatalf("%s: decoded %+v, error %v", name, decoded, err)
		}
	}
	if _, err := decodeRawSignal(Record{Value: binary, Headers: map[string]string{}}); err == nil {
		t.Fatal("binary record without content type decoded as json")
	}
}

func TestDecodeEach_WithABatchSpreadOverManyChunks_KeepsTheRecordOrder(t *testing.T) {
	records := make([]Record, 10*minimumDecodeChunk)
	for position := range records {
		records[position] = Record{Offset: int64(position)}
	}
	errOdd := errors.New("odd offset")
	values, failures := decodeEach(records, func(record Record) (string, error) {
		if record.Offset%2 == 1 {
			return "", errOdd
		}
		return strconv.FormatInt(record.Offset, 10), nil
	})
	if len(values) != len(records)/2 || len(failures) != len(records)/2 {
		t.Fatalf("values = %d, failures = %d", len(values), len(failures))
	}
	for position, value := range values {
		if value != strconv.Itoa(position*2) {
			t.Fatalf("values[%d] = %s", position, value)
		}
	}
}
