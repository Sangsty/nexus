package pdfx

import (
	"os"
	"strings"
	"testing"
)

func TestExtractsRealPDF(t *testing.T) {
	data, err := os.ReadFile("../../testdata/two-pages.pdf")
	if err != nil {
		t.Fatal(err)
	}
	pages, err := Reader{}.Pages(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != 2 {
		t.Fatalf("got %d pages, want 2", len(pages))
	}
	if !strings.Contains(pages[0], "fixture") || !strings.Contains(pages[1], "outbox") {
		t.Fatalf("unexpected text: %q", pages)
	}
}

// Hostile or truncated uploads must produce an error, never crash the worker.
func TestGarbageDoesNotPanic(t *testing.T) {
	for name, data := range map[string][]byte{
		"empty":     {},
		"not a pdf": []byte("MZ\x90\x00 definitely an exe"),
		"truncated": []byte("%PDF-1.4\n1 0 obj<<>>endobj\n"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := (Reader{}).Pages(data); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}
