// Package chunk splits text into overlapping word windows for embedding.
//
// Overlap keeps a sentence that straddles a boundary retrievable from either chunk.
// Output is deterministic: the same text always yields the same chunks, which is what
// makes re-processing a redelivered event safe (identical S3 objects, identical vector IDs).
package chunk

import (
	"fmt"
	"strings"
)

type Chunk struct {
	Index     int    `json:"index"`
	Text      string `json:"text"`
	WordStart int    `json:"word_start"` // inclusive
	WordEnd   int    `json:"word_end"`   // exclusive
}

// Split returns windows of at most maxWords words, each overlapping the previous by overlap words.
func Split(text string, maxWords, overlap int) ([]Chunk, error) {
	if maxWords <= 0 {
		return nil, fmt.Errorf("maxWords must be > 0, got %d", maxWords)
	}
	if overlap < 0 || overlap >= maxWords {
		return nil, fmt.Errorf("overlap must be in [0, maxWords), got %d", overlap)
	}
	words := strings.Fields(text)
	if len(words) == 0 {
		return nil, nil
	}
	step := maxWords - overlap
	var out []Chunk
	for start := 0; ; start += step {
		end := min(start+maxWords, len(words))
		out = append(out, Chunk{
			Index:     len(out),
			Text:      strings.Join(words[start:end], " "),
			WordStart: start,
			WordEnd:   end,
		})
		if end == len(words) {
			return out, nil
		}
	}
}
