package config

import (
	"encoding/hex"
	"net"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	fileSuffix    = "_FILE"
	keyBytes      = 32
	reasonMissing = "required"
)

func (r *Reader) ReadString(name, fallback string) string {
	value, isSet := r.readTrimmedValue(name)
	if !isSet {
		return fallback
	}
	return value
}

func (r *Reader) RequireString(name string) string {
	value, isSet := r.readTrimmedValue(name)
	if !isSet {
		r.addProblem(name, reasonMissing)
	}
	return value
}

func (r *Reader) ReadChoice(name, fallback string, choices ...string) string {
	value := r.ReadString(name, fallback)
	if !slices.Contains(choices, value) {
		r.addProblem(name, "must be one of "+strings.Join(choices, ", "))
	}
	return value
}

func (r *Reader) ReadDuration(name string, rule DurationRule) time.Duration {
	value, isSet := r.readTrimmedValue(name)
	if !isSet {
		return rule.Fallback
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		r.addProblem(name, "not a duration")
		return rule.Fallback
	}
	if duration < rule.Minimum || duration > rule.Maximum {
		r.addProblem(name, "out of range "+formatDuration(rule.Minimum)+".."+formatDuration(rule.Maximum))
	}
	return duration
}

func (r *Reader) ReadInteger(name string, rule IntegerRule) int {
	value, isSet := r.readTrimmedValue(name)
	if !isSet {
		return rule.Fallback
	}
	number, err := strconv.Atoi(value)
	if err != nil {
		r.addProblem(name, "not a number")
		return rule.Fallback
	}
	if number < rule.Minimum || number > rule.Maximum {
		r.addProblem(name, "out of range "+strconv.Itoa(rule.Minimum)+".."+strconv.Itoa(rule.Maximum))
	}
	return number
}

func (r *Reader) ReadStringList(name, fallback string, maximum int) []string {
	items := make([]string, 0)
	for item := range strings.SplitSeq(r.ReadString(name, fallback), ",") {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			items = append(items, trimmed)
		}
	}
	if len(items) > maximum {
		r.addProblem(name, "at most "+strconv.Itoa(maximum))
	}
	return items
}

func (r *Reader) ReadURL(name, fallback string, schemes ...string) *url.URL {
	value := r.ReadString(name, fallback)
	if value == "" {
		return nil
	}
	return r.parseURL(name, value, schemes)
}

func (r *Reader) RequireURL(name string, schemes ...string) *url.URL {
	value := r.RequireString(name)
	if value == "" {
		return nil
	}
	return r.parseURL(name, value, schemes)
}

func (r *Reader) parseURL(name, value string, schemes []string) *url.URL {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" {
		r.addProblem(name, "not a URL")
		return nil
	}
	if !slices.Contains(schemes, parsed.Scheme) {
		r.addProblem(name, "scheme must be one of "+strings.Join(schemes, ", "))
	}
	return parsed
}

func (r *Reader) ReadAddress(name, fallback string) string {
	value := r.ReadString(name, fallback)
	r.validateAddress(name, value)
	return value
}

func (r *Reader) RequireAddress(name string) string {
	value := r.RequireString(name)
	if value != "" {
		r.validateAddress(name, value)
	}
	return value
}

func (r *Reader) validateAddress(name, value string) {
	if _, _, err := net.SplitHostPort(value); err != nil {
		r.addProblem(name, "not a host:port address")
	}
}

func (r *Reader) ReadPrefixList(name string, maximum int) []netip.Prefix {
	prefixes := make([]netip.Prefix, 0)
	for _, item := range r.ReadStringList(name, "", maximum) {
		prefix, err := netip.ParsePrefix(item)
		if err != nil {
			r.addProblem(name, "not a list of CIDRs")
			continue
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes
}

func (r *Reader) ReadSecret(name string) string {
	value, isSet := r.ReadOptionalSecret(name)
	if !isSet {
		r.addProblem(name, reasonMissing)
	}
	return value
}

func (r *Reader) ReadOptionalSecret(name string) (string, bool) {
	value, isValueSet := r.readTrimmedValue(name)
	path, isFileSet := r.readTrimmedValue(name + fileSuffix)
	if isValueSet && isFileSet {
		r.addProblem(name, "set either "+name+" or "+name+fileSuffix)
		return "", true
	}
	if !isFileSet {
		return value, isValueSet
	}
	content, err := os.ReadFile(path)
	if err != nil {
		r.addProblem(name+fileSuffix, "file not readable")
		return "", true
	}
	return strings.TrimRight(string(content), "\r\n"), true
}

func (r *Reader) ReadKey(name string) []byte {
	value := r.ReadSecret(name)
	if value == "" {
		return nil
	}
	key, err := hex.DecodeString(value)
	if err != nil || len(key) != keyBytes {
		r.addProblem(name, "must be 64 hex characters")
		return nil
	}
	return key
}
