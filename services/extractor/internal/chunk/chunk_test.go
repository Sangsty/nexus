package chunk

import (
	"strings"
	"testing"
)

func words(n int) string {
	w := make([]string, n)
	for i := range w {
		w[i] = "w"
	}
	return strings.Join(w, " ")
}

func TestSplitCoversAllWordsWithOverlap(t *testing.T) {
	chunks, err := Split(words(1000), 400, 50)
	if err != nil {
		t.Fatal(err)
	}
	// starts at 0, 350, 700 -> 3 chunks; last ends exactly at 1000
	if len(chunks) != 3 {
		t.Fatalf("got %d chunks", len(chunks))
	}
	for i := 1; i < len(chunks); i++ {
		if overlap := chunks[i-1].WordEnd - chunks[i].WordStart; overlap != 50 {
			t.Fatalf("chunk %d overlap = %d", i, overlap)
		}
	}
	if chunks[0].WordStart != 0 || chunks[len(chunks)-1].WordEnd != 1000 {
		t.Fatal("chunks do not cover the whole text")
	}
}

func TestSplitShortTextIsOneChunk(t *testing.T) {
	chunks, _ := Split("hello   brave\n\nnew world", 400, 50)
	if len(chunks) != 1 || chunks[0].Text != "hello brave new world" {
		t.Fatalf("got %+v", chunks)
	}
}

func TestSplitExactMultipleHasNoEmptyTail(t *testing.T) {
	chunks, _ := Split(words(10), 5, 0)
	if len(chunks) != 2 {
		t.Fatalf("got %d chunks, want 2", len(chunks))
	}
}

func TestSplitEmptyAndInvalid(t *testing.T) {
	if c, err := Split("   ", 10, 2); err != nil || c != nil {
		t.Fatalf("empty text: %v %v", c, err)
	}
	if _, err := Split("a b", 0, 0); err == nil {
		t.Fatal("expected error for maxWords=0")
	}
	if _, err := Split("a b", 5, 5); err == nil {
		t.Fatal("expected error for overlap >= maxWords")
	}
}

func TestSplitIsDeterministic(t *testing.T) {
	a, _ := Split(words(777), 100, 10)
	b, _ := Split(words(777), 100, 10)
	if len(a) != len(b) {
		t.Fatal("nondeterministic")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatal("nondeterministic")
		}
	}
}
