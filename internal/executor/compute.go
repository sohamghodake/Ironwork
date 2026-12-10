package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// --- hash ---

const (
	defaultDifficulty = 16
	maxDifficulty     = 28
	hashCancelCheck   = 1 << 12 // nonces tried between context polls
)

// hashTask is a proof-of-work search: find the smallest nonce such that
// sha256(data ":" nonce) starts with `difficulty` zero bits. Pure CPU with a
// tunable cost — every extra bit doubles the expected work (at ~13M hashes/s
// per core: 16 bits is milliseconds, 24 bits about a second, the 28-bit cap
// ~20 s) — and a result anyone can verify with a single hash.
type hashTask struct {
	Type       string `json:"type,omitempty"`
	Data       string `json:"data"`
	Difficulty int    `json:"difficulty"` // leading zero bits; default 16, max 28
}

type hashResult struct {
	Data       string  `json:"data"`
	Difficulty int     `json:"difficulty"`
	Nonce      uint64  `json:"nonce"`
	Hash       string  `json:"hash"`
	Iterations uint64  `json:"iterations"`
	HashRate   float64 `json:"hashes_per_sec"`
	ElapsedMS  int64   `json:"elapsed_ms"`
}

func parseHash(raw []byte) (Task, error) {
	var t hashTask
	if err := decodeStrict(raw, &t); err != nil {
		return nil, err
	}
	if t.Difficulty == 0 {
		t.Difficulty = defaultDifficulty
	}
	if t.Difficulty < 1 || t.Difficulty > maxDifficulty {
		return nil, fmt.Errorf("difficulty must be between 1 and %d bits", maxDifficulty)
	}
	return &t, nil
}

func (*hashTask) Kind() string { return KindHash }

func (t *hashTask) Run(ctx context.Context, rt Runtime) (any, error) {
	start := time.Now()
	expected := math.Exp2(float64(t.Difficulty))
	rt.Logf("searching for a %d-bit zero prefix: ~%.0f hashes expected", t.Difficulty, expected)

	prefix := []byte(t.Data + ":")
	buf := append(make([]byte, 0, len(prefix)+20), prefix...)
	for nonce := uint64(0); ; nonce++ {
		if nonce%hashCancelCheck == 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
			// The search is memoryless, so "progress" is the probability of
			// having found a solution by now: 1 - e^(-tried/expected).
			rt.Progress(-math.Expm1(-float64(nonce) / expected))
		}
		buf = strconv.AppendUint(buf[:len(prefix)], nonce, 10)
		sum := sha256.Sum256(buf)
		if leadingZeroBits(sum[:]) >= t.Difficulty {
			elapsed := time.Since(start)
			rate := float64(nonce+1) / math.Max(elapsed.Seconds(), 1e-9)
			rt.Logf("found nonce %d after %d hashes (%.1f MH/s)", nonce, nonce+1, rate/1e6)
			rt.Progress(1)
			return hashResult{
				Data:       t.Data,
				Difficulty: t.Difficulty,
				Nonce:      nonce,
				Hash:       hex.EncodeToString(sum[:]),
				Iterations: nonce + 1,
				HashRate:   math.Round(rate),
				ElapsedMS:  elapsed.Milliseconds(),
			}, nil
		}
	}
}

// leadingZeroBits counts the zero bits before the first set bit of b.
func leadingZeroBits(b []byte) int {
	n := 0
	for _, x := range b {
		if x != 0 {
			return n + bits.LeadingZeros8(x)
		}
		n += 8
	}
	return n
}

// --- primes ---

const (
	defaultPrimesLimit = 1_000_000
	maxPrimesLimit     = 50_000_000
	primesCancelCheck  = 1 << 16 // integers visited between context polls
)

// primesTask counts the primes up to limit with a sieve of Eratosthenes:
// CPU-bound like hash, but with a memory footprint proportional to the input
// (one bit per integer, ~6 MB at the cap) — a different shape of load.
type primesTask struct {
	Type  string `json:"type,omitempty"`
	Limit int    `json:"limit"` // default 1_000_000, max 50_000_000
}

type primesResult struct {
	Limit     int   `json:"limit"`
	Count     int   `json:"count"`
	Largest   int   `json:"largest"`
	ElapsedMS int64 `json:"elapsed_ms"`
}

func parsePrimes(raw []byte) (Task, error) {
	var t primesTask
	if err := decodeStrict(raw, &t); err != nil {
		return nil, err
	}
	if t.Limit == 0 {
		t.Limit = defaultPrimesLimit
	}
	if t.Limit < 2 || t.Limit > maxPrimesLimit {
		return nil, fmt.Errorf("limit must be between 2 and %d", maxPrimesLimit)
	}
	return &t, nil
}

func (*primesTask) Kind() string { return KindPrimes }

func (t *primesTask) Run(ctx context.Context, rt Runtime) (any, error) {
	start := time.Now()
	n := t.Limit
	composite := make([]uint64, n/64+1)
	rt.Logf("sieving %d integers (%d KiB bitmap)", n, len(composite)*8/1024)
	count, largest := 0, 0
	for i := 2; i <= n; i++ {
		if i%primesCancelCheck == 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
			rt.Progress(float64(i) / float64(n))
		}
		if composite[i>>6]&(1<<(i&63)) != 0 {
			continue
		}
		count++
		largest = i
		if i <= n/i { // i*i <= n without overflow
			for j := i * i; j <= n; j += i {
				composite[j>>6] |= 1 << (j & 63)
			}
		}
	}
	rt.Progress(1)
	return primesResult{Limit: n, Count: count, Largest: largest, ElapsedMS: time.Since(start).Milliseconds()}, nil
}

// --- wordcount ---

const (
	defaultTopWords = 5
	maxTopWords     = 50
)

// wordCountTask is the classic data-processing job: tokenize text, count
// lines, words, characters and distinct words, and rank the most frequent
// words. Bounded by the gateway's 1 MiB request cap.
type wordCountTask struct {
	Type string `json:"type,omitempty"`
	Text string `json:"text"`
	Top  int    `json:"top"` // top words to report; default 5, max 50
}

type wordCount struct {
	Word  string `json:"word"`
	Count int    `json:"count"`
}

type wordCountResult struct {
	Lines     int         `json:"lines"`
	Words     int         `json:"words"`
	Chars     int         `json:"chars"`
	Unique    int         `json:"unique"`
	Top       []wordCount `json:"top"`
	ElapsedMS int64       `json:"elapsed_ms"`
}

func parseWordCount(raw []byte) (Task, error) {
	var t wordCountTask
	if err := decodeStrict(raw, &t); err != nil {
		return nil, err
	}
	if t.Text == "" {
		return nil, errors.New("text is required")
	}
	if t.Top == 0 {
		t.Top = defaultTopWords
	}
	if t.Top < 1 || t.Top > maxTopWords {
		return nil, fmt.Errorf("top must be between 1 and %d", maxTopWords)
	}
	return &t, nil
}

func (*wordCountTask) Kind() string { return KindWordCount }

func (t *wordCountTask) Run(_ context.Context, rt Runtime) (any, error) {
	start := time.Now()

	freq := map[string]int{}
	words := 0
	for _, w := range strings.FieldsFunc(strings.ToLower(t.Text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r) && r != '\''
	}) {
		freq[w]++
		words++
	}
	rt.Progress(0.8)

	// Most frequent first; ties break alphabetically so the result is
	// deterministic across workers.
	top := make([]wordCount, 0, len(freq))
	for w, c := range freq {
		top = append(top, wordCount{Word: w, Count: c})
	}
	sort.Slice(top, func(i, j int) bool {
		if top[i].Count != top[j].Count {
			return top[i].Count > top[j].Count
		}
		return top[i].Word < top[j].Word
	})
	if len(top) > t.Top {
		top = top[:t.Top]
	}

	lines := strings.Count(t.Text, "\n")
	if !strings.HasSuffix(t.Text, "\n") {
		lines++
	}
	rt.Logf("tokenized %d words (%d distinct) over %d lines", words, len(freq), lines)
	rt.Progress(1)
	return wordCountResult{
		Lines:     lines,
		Words:     words,
		Chars:     utf8.RuneCountInString(t.Text),
		Unique:    len(freq),
		Top:       top,
		ElapsedMS: time.Since(start).Milliseconds(),
	}, nil
}
