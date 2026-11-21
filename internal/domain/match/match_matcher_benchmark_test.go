package match

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

const (
	benchmarkWatches        = 1000
	benchmarkTenants        = 50
	benchmarkTexts          = 10000
	benchmarkWordsPerText   = 30
	benchmarkVocabularySize = 5000
	benchmarkSeed           = 42
)

func BenchmarkMatcher_Match(b *testing.B) {
	random := rand.New(rand.NewPCG(benchmarkSeed, benchmarkSeed))
	vocabulary := generateVocabulary(benchmarkVocabularySize)
	matcher := NewMatcher(generateWatches(b, random, vocabulary))
	signals := generateSignals(b, random, vocabulary)
	index := 0
	for b.Loop() {
		matcher.Match(signals[index%len(signals)])
		index++
	}
}

func generateVocabulary(size int) []string {
	words := make([]string, size)
	for index := range words {
		words[index] = "word" + strconv.Itoa(index)
	}
	return words
}

func generateWatches(b *testing.B, random *rand.Rand, vocabulary []string) []watch.Watch {
	watches := make([]watch.Watch, benchmarkWatches)
	for index := range watches {
		query := pickWord(random, vocabulary) + " (" + pickWord(random, vocabulary) + " OR " +
			pickWord(random, vocabulary) + ") -" + pickWord(random, vocabulary)
		watches[index] = enabledWatch(b, "w"+strconv.Itoa(index), "t"+strconv.Itoa(index%benchmarkTenants), query)
	}
	return watches
}

func generateSignals(b *testing.B, random *rand.Rand, vocabulary []string) []signal.Signal {
	signals := make([]signal.Signal, benchmarkTexts)
	for index := range signals {
		signals[index] = buildSignal(b, signal.SourceBluesky, "", generateText(random, vocabulary))
	}
	return signals
}

func generateText(random *rand.Rand, vocabulary []string) string {
	words := make([]string, benchmarkWordsPerText)
	for position := range words {
		words[position] = pickWord(random, vocabulary)
	}
	return strings.Join(words, " ")
}

func pickWord(random *rand.Rand, vocabulary []string) string {
	return vocabulary[random.IntN(len(vocabulary))]
}
