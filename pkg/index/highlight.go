package index

import (
	"strings"
	"unicode"
)

// HighlightConfig controls snippet generation.
type HighlightConfig struct {
	MaxFragments int    // max fragments per result (default 3)
	FragmentSize int    // runes per fragment (default 150)
	PreTag       string // highlight start tag (default "<mark>")
	PostTag      string // highlight end tag (default "</mark>")
}

// DefaultHighlightConfig returns sensible defaults.
func DefaultHighlightConfig() HighlightConfig {
	return HighlightConfig{
		MaxFragments: 3,
		FragmentSize: 150,
		PreTag:       "<mark>",
		PostTag:      "</mark>",
	}
}

// Highlight extracts fragments from content that contain query terms,
// wrapping matched terms with pre/post tags.
// Returns up to MaxFragments snippets.
func Highlight(content, query string, cfg HighlightConfig) []string {
	if content == "" || query == "" {
		return nil
	}

	if cfg.MaxFragments <= 0 {
		cfg.MaxFragments = 3
	}
	if cfg.FragmentSize <= 0 {
		cfg.FragmentSize = 150
	}
	if cfg.PreTag == "" {
		cfg.PreTag = "<mark>"
	}
	if cfg.PostTag == "" {
		cfg.PostTag = "</mark>"
	}

	queryTerms := tokenize(strings.ToLower(query))
	if len(queryTerms) == 0 {
		return nil
	}

	termSet := make(map[string]bool, len(queryTerms))
	for _, t := range queryTerms {
		termSet[t] = true
	}

	// Scan content into rune positions of exact matching word tokens.
	runes := []rune(content)
	type match struct {
		pos int // rune position in content
	}
	var matches []match
	for i := 0; i < len(runes); {
		if !unicode.IsLetter(runes[i]) && !unicode.IsDigit(runes[i]) {
			i++
			continue
		}
		start := i
		for i < len(runes) && (unicode.IsLetter(runes[i]) || unicode.IsDigit(runes[i])) {
			i++
		}
		tok := strings.ToLower(string(runes[start:i]))
		if termSet[tok] {
			matches = append(matches, match{pos: start})
		}
	}

	if len(matches) == 0 {
		// No matches — return first fragment as context.
		if len(runes) > cfg.FragmentSize {
			return []string{string(runes[:cfg.FragmentSize]) + "..."}
		}
		return []string{content}
	}

	var fragments []string
	used := make(map[int]bool)

	for _, m := range matches {
		if len(fragments) >= cfg.MaxFragments {
			break
		}

		fragStart := m.pos - cfg.FragmentSize/2
		if fragStart < 0 {
			fragStart = 0
		}
		fragEnd := fragStart + cfg.FragmentSize
		if fragEnd > len(runes) {
			fragEnd = len(runes)
		}

		// Snap to word boundaries safely within [0, len(runes)] without
		// letting fragStart cross fragEnd or skip past the matched token.
		if fragStart > 0 {
			snapped := fragStart
			for snapped < m.pos && !unicode.IsSpace(runes[snapped]) {
				snapped++
			}
			if snapped < m.pos {
				fragStart = snapped
			}
		}
		for fragEnd < len(runes) && fragEnd > 0 && !unicode.IsSpace(runes[fragEnd-1]) {
			fragEnd++
		}
		if fragStart >= fragEnd {
			continue
		}

		bucket := fragStart / cfg.FragmentSize
		if used[bucket] {
			continue
		}
		used[bucket] = true

		fragment := strings.TrimSpace(string(runes[fragStart:fragEnd]))
		fragment = highlightTerms(fragment, termSet, cfg.PreTag, cfg.PostTag)

		prefix := ""
		suffix := ""
		if fragStart > 0 {
			prefix = "..."
		}
		if fragEnd < len(runes) {
			suffix = "..."
		}

		fragments = append(fragments, prefix+fragment+suffix)
	}

	return fragments
}

// highlightTerms wraps matching terms in the fragment with pre/post tags
// without relying on byte offsets derived from lowercased strings.
func highlightTerms(fragment string, terms map[string]bool, preTag, postTag string) string {
	isNonWord := func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}
	words := strings.Fields(fragment)
	for i, word := range words {
		wr := []rune(word)
		start := 0
		for start < len(wr) && isNonWord(wr[start]) {
			start++
		}
		end := len(wr)
		for end > start && isNonWord(wr[end-1]) {
			end--
		}
		if start >= end {
			continue
		}
		core := string(wr[start:end])
		if terms[strings.ToLower(core)] {
			words[i] = string(wr[:start]) + preTag + core + postTag + string(wr[end:])
		}
	}
	return strings.Join(words, " ")
}

// tokenize splits text into lowercase word tokens.
func tokenize(text string) []string {
	return strings.FieldsFunc(text, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}
