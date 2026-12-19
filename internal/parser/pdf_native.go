package parser

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/ledongthuc/pdf"
)

const (
	maxPDFInputBytes  = 50 << 20 // 50 MiB input limit
	maxPDFPages       = 2000     // max pages parsed per document
	maxPDFOutputBytes = 10 << 20 // 10 MiB extracted text cap
)

// NativePDFParser extracts text from PDFs using a pure Go library.
// This is a lightweight fallback when the Docling sidecar is unavailable.
// It handles simple text-based PDFs but lacks layout analysis, table
// extraction, and OCR capabilities of the sidecar.
type NativePDFParser struct{}

// NewNativePDFParser creates a Go-native PDF text extractor.
func NewNativePDFParser() *NativePDFParser {
	return &NativePDFParser{}
}

func (p *NativePDFParser) Parse(ctx context.Context, content []byte, _ string) (result *ParseResult, err error) {
	if len(content) > maxPDFInputBytes {
		return nil, fmt.Errorf("pdf input exceeds limit (%d > %d bytes)", len(content), maxPDFInputBytes)
	}

	// ledongthuc/pdf can panic on malformed or adversarial PDFs; convert any
	// panic into an error so a single document cannot crash the process.
	defer func() {
		if r := recover(); r != nil {
			result = nil
			err = fmt.Errorf("pdf parser panic: %v", r)
		}
	}()

	reader, err := pdf.NewReader(bytes.NewReader(content), int64(len(content)))
	if err != nil {
		return nil, fmt.Errorf("pdf open: %w", err)
	}

	var sb strings.Builder
	pageCount := reader.NumPage()
	limitPages := pageCount
	if limitPages > maxPDFPages {
		limitPages = maxPDFPages
	}

	for i := 1; i <= limitPages; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page := reader.Page(i)
		if page.V.IsNull() {
			continue
		}
		text, err := page.GetPlainText(nil)
		if err != nil {
			continue // skip unreadable pages
		}
		trimmed := strings.TrimSpace(text)
		if trimmed != "" {
			if sb.Len() > 0 {
				sb.WriteString("\n\n")
			}
			remaining := maxPDFOutputBytes - sb.Len()
			if remaining <= 0 {
				break
			}
			if len(trimmed) > remaining {
				sb.WriteString(trimmed[:remaining])
				break
			}
			sb.WriteString(trimmed)
		}
	}

	metadata := map[string]string{
		"page_count": fmt.Sprintf("%d", pageCount),
		"parser":     "native-go",
	}

	return &ParseResult{
		Markdown: sb.String(),
		Metadata: metadata,
	}, nil
}

func (p *NativePDFParser) SupportedTypes() []string {
	return []string{"application/pdf"}
}
