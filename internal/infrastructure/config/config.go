package config

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

type DurationRule struct {
	Fallback time.Duration
	Minimum  time.Duration
	Maximum  time.Duration
}

type IntegerRule struct {
	Fallback int
	Minimum  int
	Maximum  int
}

type InvalidConfigurationError struct {
	Problems []string
}

func (e *InvalidConfigurationError) Error() string {
	return "invalid configuration: " + strings.Join(e.Problems, "; ")
}

type Reader struct {
	lookup   func(string) (string, bool)
	problems []string
}

func NewReader(lookup func(string) (string, bool)) *Reader {
	return &Reader{lookup: lookup}
}

func (r *Reader) ValidateValues() error {
	if len(r.problems) == 0 {
		return nil
	}
	problems := slices.Clone(r.problems)
	slices.Sort(problems)
	return &InvalidConfigurationError{Problems: problems}
}

func (r *Reader) addProblem(name, reason string) {
	r.problems = append(r.problems, name+": "+reason)
}

func (r *Reader) readTrimmedValue(name string) (string, bool) {
	value, isSet := r.lookup(name)
	if !isSet || strings.TrimSpace(value) == "" {
		return "", false
	}
	return strings.TrimSpace(value), true
}

func formatDuration(duration time.Duration) string {
	if duration%time.Second == 0 {
		return strconv.FormatInt(int64(duration/time.Second), 10) + "s"
	}
	return duration.String()
}
