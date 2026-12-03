// Package extract turns raw document bytes into normalised plain text.
package extract

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/Sangsty/nexus/services/extractor/internal/fail"
)

// ErrNoText is returned when a document parses but has no extractable text
// (e.g. a scanned PDF with no text layer). Permanent: retrying won't add text.
var ErrNoText = errors.New("document contains no extractable text")

// PDFReader extracts per-page text from a PDF. Implemented by package pdfx.
type PDFReader interface {
	Pages(data []byte) ([]string, error)
}

type Document struct {
	Text  string
	Pages int
}

type Extractor struct {
	PDF PDFReader
}

var (
	manyBlankLines = regexp.MustCompile(`\n{3,}`)
	spaceRuns      = regexp.MustCompile(`[ \t\f\v]+`)
)

// Extract dispatches on content type. All errors it returns are permanent.
func (e Extractor) Extract(contentType string, data []byte) (Document, error) {
	switch contentType {
	case "application/pdf":
		if e.PDF == nil {
			return Document{}, fail.Permanent(errors.New("no PDF reader configured"))
		}
		pages, err := e.PDF.Pages(data)
		if err != nil {
			return Document{}, fail.Permanent(fmt.Errorf("parse pdf: %w", err))
		}
		text := Normalize(strings.Join(pages, "\n\n"))
		if text == "" {
			return Document{}, fail.Permanent(ErrNoText)
		}
		return Document{Text: text, Pages: len(pages)}, nil

	case "text/plain", "text/markdown":
		if !utf8.Valid(data) {
			return Document{}, fail.Permanent(errors.New("text document is not valid UTF-8"))
		}
		text := Normalize(string(data))
		if text == "" {
			return Document{}, fail.Permanent(ErrNoText)
		}
		return Document{Text: text, Pages: 1}, nil

	default:
		return Document{}, fail.Permanent(fmt.Errorf("unsupported content type %q", contentType))
	}
}

// Normalize unifies line endings, collapses runs of spaces and blank lines, and trims.
func Normalize(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = strings.ReplaceAll(s, "\x00", "")
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimSpace(spaceRuns.ReplaceAllString(l, " "))
	}
	s = strings.Join(lines, "\n")
	s = manyBlankLines.ReplaceAllString(s, "\n\n")
	return strings.TrimSpace(s)
}
