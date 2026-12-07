package signal

import (
	"errors"
	"maps"
	"strconv"
	"strings"
	"testing"
)

func buildAttributeValues(count int) map[string]string {
	values := map[string]string{}
	for index := range count {
		values["key_"+strings.Repeat("a", index+1)] = strconv.Itoa(index)
	}
	return values
}

func TestNewAttributes_Boundaries(t *testing.T) {
	cases := []struct {
		name   string
		values map[string]string
		err    error
	}{
		{name: "no attributes", values: nil},
		{name: "16 keys", values: buildAttributeValues(16)},
		{name: "17 keys", values: buildAttributeValues(17), err: ErrTooManyAttributes},
		{name: "key with a digit", values: map[string]string{"key1": "x"}, err: ErrInvalidAttributeKey},
		{name: "key starting with an underscore", values: map[string]string{"_key": "x"}, err: ErrInvalidAttributeKey},
		{name: "uppercase key", values: map[string]string{"Title": "x"}, err: ErrInvalidAttributeKey},
		{name: "empty key", values: map[string]string{"": "x"}, err: ErrInvalidAttributeKey},
		{name: "32-character key", values: map[string]string{"k" + strings.Repeat("e", 31): "x"}},
		{name: "33-character key", values: map[string]string{"k" + strings.Repeat("e", 32): "x"}, err: ErrInvalidAttributeKey},
		{name: "512 runes", values: map[string]string{AttributeTitle: strings.Repeat("é", 512)}},
		{name: "513 runes", values: map[string]string{AttributeTitle: strings.Repeat("é", 513)}, err: ErrAttributeValueTooLong},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			attributes, err := NewAttributes(testCase.values)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && len(attributes.Values()) != len(testCase.values) {
				t.Fatalf("values = %v, want %v", attributes.Values(), testCase.values)
			}
		})
	}
}

func TestAttributes_Values_IsACopy(t *testing.T) {
	source := map[string]string{AttributeOrganization: "Acme"}
	attributes, err := NewAttributes(source)
	if err != nil {
		t.Fatal(err)
	}
	source[AttributeOrganization] = "Changed"
	attributes.Values()[AttributeOrganization] = "Changed"
	if attributes.Value(AttributeOrganization) != "Acme" {
		t.Fatalf("organization = %q, want Acme", attributes.Value(AttributeOrganization))
	}
	if !maps.Equal(attributes.Values(), map[string]string{AttributeOrganization: "Acme"}) {
		t.Fatalf("values = %v", attributes.Values())
	}
}

func TestAttributes_Value_Missing(t *testing.T) {
	var attributes Attributes
	if attributes.Value(AttributeTitle) != "" || attributes.Values() == nil || len(attributes.Values()) != 0 {
		t.Fatalf("attributes = %+v", attributes)
	}
}
