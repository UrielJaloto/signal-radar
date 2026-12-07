package signal

import (
	"errors"
	"regexp"
	"unicode/utf8"
)

const (
	AttributeOrganization = "organization"
	AttributeTitle        = "title"
	AttributeLocation     = "location"
)

const (
	maximumAttributes          = 16
	maximumAttributeValueRunes = 512
)

var (
	ErrTooManyAttributes     = errors.New("too many signal attributes")
	ErrInvalidAttributeKey   = errors.New("invalid signal attribute key")
	ErrAttributeValueTooLong = errors.New("signal attribute value too long")
)

var attributeKeyPattern = regexp.MustCompile(`^[a-z][a-z_]{0,31}$`)

type Attributes struct {
	values map[string]string
}

func NewAttributes(values map[string]string) (Attributes, error) {
	if len(values) > maximumAttributes {
		return Attributes{}, ErrTooManyAttributes
	}
	for key, value := range values {
		if err := validateAttribute(key, value); err != nil {
			return Attributes{}, err
		}
	}
	return Attributes{values: copyValues(values)}, nil
}

func copyValues(values map[string]string) map[string]string {
	copied := make(map[string]string, len(values))
	for key, value := range values {
		copied[key] = value
	}
	return copied
}

func validateAttribute(key, value string) error {
	if !attributeKeyPattern.MatchString(key) {
		return ErrInvalidAttributeKey
	}
	if utf8.RuneCountInString(value) > maximumAttributeValueRunes {
		return ErrAttributeValueTooLong
	}
	return nil
}

func (a Attributes) Value(key string) string {
	return a.values[key]
}

func (a Attributes) Values() map[string]string {
	return copyValues(a.values)
}
