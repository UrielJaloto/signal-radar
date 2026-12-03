package main

import (
	"bufio"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

type bucket struct {
	upper float64
	count float64
}

func ParseBuckets(exposition io.Reader, metric string) []bucket {
	totals := map[float64]float64{}
	scanner := bufio.NewScanner(exposition)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, metric+"_bucket{") {
			continue
		}
		upper, count, isValid := parseBucketLine(line)
		if isValid {
			totals[upper] += count
		}
	}
	buckets := make([]bucket, 0, len(totals))
	for upper, count := range totals {
		buckets = append(buckets, bucket{upper: upper, count: count})
	}
	sort.Slice(buckets, func(left, right int) bool { return buckets[left].upper < buckets[right].upper })
	return buckets
}

func parseBucketLine(line string) (float64, float64, bool) {
	_, afterLabel, hasLabel := strings.Cut(line, `le="`)
	bound, rest, hasBound := strings.Cut(afterLabel, `"`)
	fields := strings.Fields(rest)
	if !hasLabel || !hasBound || len(fields) == 0 {
		return 0, 0, false
	}
	upper, err := strconv.ParseFloat(strings.Replace(bound, "+Inf", "Inf", 1), 64)
	count, countErr := strconv.ParseFloat(fields[len(fields)-1], 64)
	return upper, count, err == nil && countErr == nil
}

func HistogramQuantile(quantile float64, buckets []bucket) float64 {
	if len(buckets) == 0 || buckets[len(buckets)-1].count == 0 {
		return math.NaN()
	}
	rank := quantile * buckets[len(buckets)-1].count
	previous := bucket{}
	for _, current := range buckets {
		if current.count >= rank {
			return interpolate(previous, current, rank)
		}
		previous = current
	}
	return previous.upper
}

func interpolate(previous, current bucket, rank float64) float64 {
	if math.IsInf(current.upper, 1) {
		return previous.upper
	}
	return previous.upper + (current.upper-previous.upper)*(rank-previous.count)/max(current.count-previous.count, 1)
}
