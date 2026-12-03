// Package pdfx adapts github.com/ledongthuc/pdf to extract.PDFReader.
package pdfx

import (
	"bytes"
	"fmt"

	"github.com/ledongthuc/pdf"
)

type Reader struct{}

// Pages returns the plain text of each page. The underlying library can panic on
// malformed input; a hostile upload must never crash the worker, so panics become errors
// (which the extractor treats as permanent -> dead letter).
func (Reader) Pages(data []byte) (pages []string, err error) {
	defer func() {
		if r := recover(); r != nil {
			pages, err = nil, fmt.Errorf("pdf parser panic: %v", r)
		}
	}()

	r, err := pdf.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	n := r.NumPage()
	pages = make([]string, 0, n)
	for i := 1; i <= n; i++ { // pages are 1-indexed
		p := r.Page(i)
		if p.V.IsNull() {
			pages = append(pages, "")
			continue
		}
		text, err := p.GetPlainText(nil)
		if err != nil {
			return nil, fmt.Errorf("page %d: %w", i, err)
		}
		pages = append(pages, text)
	}
	return pages, nil
}
