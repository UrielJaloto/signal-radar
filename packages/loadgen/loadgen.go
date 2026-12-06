package main

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	matchingShare  = 0.05
	duplicateShare = 0.01
	alertTerm      = "loadalert"
	alertedPosts   = 20
	canaryTerm     = "loadcanary"
)

var vocabulary = []string{"release", "deploy", "latency", "queue", "cache", "index", "schema", "build", "rollout", "metrics", "budget", "review"}

type Post struct {
	Author    string
	RecordKey string
	Text      string
	Term      string
}

func (p Post) URL() string {
	return "https://bsky.app/profile/did:plc:" + p.Author + "/post/" + p.RecordKey
}

func BuildPosts(count int, terms []string, random *rand.Rand) []Post {
	matching := int(math.Round(float64(count) * matchingShare))
	duplicates := int(math.Round(float64(count) * duplicateShare))
	unique := count - duplicates
	posts := make([]Post, 0, count)
	for index := range unique {
		posts = append(posts, buildPost(index, selectPostTerm(index, matching, terms, random), random))
	}
	for index := range duplicates {
		posts = append(posts, posts[index*unique/max(duplicates, 1)])
	}
	random.Shuffle(len(posts), func(left, right int) { posts[left], posts[right] = posts[right], posts[left] })
	return posts
}

func BuildCanary(run string, terms []string) Post {
	words := append([]string{canaryTerm}, terms...)
	return Post{Author: "canary", RecordKey: run + "-canary", Text: strings.Join(words, " "), Term: canaryTerm}
}

func StampRun(posts []Post, run string) []Post {
	for index := range posts {
		posts[index].RecordKey = run + "-" + posts[index].RecordKey
	}
	return posts
}

func selectPostTerm(index, matching int, terms []string, random *rand.Rand) string {
	switch {
	case index < matching:
		return terms[random.IntN(len(terms))]
	case index < matching+alertedPosts:
		return alertTerm
	}
	return ""
}

func buildPost(index int, term string, random *rand.Rand) Post {
	words := make([]string, 0, 8)
	for range 6 {
		words = append(words, vocabulary[random.IntN(len(vocabulary))])
	}
	if term != "" {
		words = append(words, term)
	}
	return Post{Author: fmt.Sprintf("load%d", index%997), RecordKey: fmt.Sprintf("r%09d", index), Text: strings.Join(words, " "), Term: term}
}

func Percentile(samples []time.Duration, percentile float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	rank := int(math.Ceil(percentile/100*float64(len(sorted)))) - 1
	return sorted[min(max(rank, 0), len(sorted)-1)]
}

func CheckIndexed(expected, indexed []string) error {
	remaining := map[string]int{}
	for _, key := range expected {
		remaining[key]++
	}
	var problems []error
	for _, key := range indexed {
		if remaining[key] == 0 {
			problems = append(problems, fmt.Errorf("unexpected or duplicated row %s", key))
			continue
		}
		remaining[key]--
	}
	missing := make([]string, 0)
	for key, count := range remaining {
		if count > 0 {
			missing = append(missing, key)
		}
	}
	sort.Strings(missing)
	for _, key := range missing {
		problems = append(problems, fmt.Errorf("missing row %s", key))
	}
	return errors.Join(problems...)
}
