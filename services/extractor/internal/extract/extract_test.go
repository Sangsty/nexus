package extract

import (
	"errors"
	"testing"

	"github.com/Sangsty/nexus/services/extractor/internal/fail"
)

type pdfStub struct {
	pages []string
	err   error
}

func (p pdfStub) Pages([]byte) ([]string, error) { return p.pages, p.err }

func TestNormalize(t *testing.T) {
	in := "  Title\r\n\r\n\r\n\r\nPara   one\tcontinues\x00\n\n\n\nPara two  "
	want := "Title\n\nPara one continues\n\nPara two"
	if got := Normalize(in); got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestPDFJoinsPagesAndCountsThem(t *testing.T) {
	e := Extractor{PDF: pdfStub{pages: []string{"one", "", "three"}}}
	doc, err := e.Extract("application/pdf", nil)
	if err != nil || doc.Pages != 3 || doc.Text != "one\n\nthree" {
		t.Fatalf("doc=%+v err=%v", doc, err)
	}
}

func TestErrorsArePermanent(t *testing.T) {
	cases := map[string]struct {
		e  Extractor
		ct string
		b  []byte
	}{
		"scanned pdf":    {Extractor{PDF: pdfStub{pages: []string{"  ", ""}}}, "application/pdf", nil},
		"corrupt pdf":    {Extractor{PDF: pdfStub{err: errors.New("bad xref")}}, "application/pdf", nil},
		"no pdf reader":  {Extractor{}, "application/pdf", nil},
		"unsupported":    {Extractor{}, "application/zip", []byte("PK")},
		"invalid utf8":   {Extractor{}, "text/plain", []byte{0xc3, 0x28}},
		"whitespace txt": {Extractor{}, "text/markdown", []byte(" \n ")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := tc.e.Extract(tc.ct, tc.b)
			if err == nil || !fail.IsPermanent(err) {
				t.Fatalf("want permanent error, got %v", err)
			}
		})
	}
}
