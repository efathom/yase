//go:build cgo

package chunking

import (
	"strings"
	"testing"

	"github.com/smacker/go-tree-sitter/golang"
)

func TestASTChunkerGoFunctions(t *testing.T) {
	code := []byte(`package main

func hello() {
	println("hello")
}

func world() {
	println("world")
}

func add(a, b int) int {
	return a + b
}
`)
	chunks := ASTChunker(code, golang.GetLanguage())
	if len(chunks) != 3 {
		t.Errorf("expected 3 chunks, got %d", len(chunks))
		for i, c := range chunks {
			t.Logf("chunk %d: %s", i, c)
		}
	}
}

func TestASTChunkerPreservesScope(t *testing.T) {
	// A single large function should stay as one chunk
	var sb strings.Builder
	sb.WriteString("package main\n\nfunc bigFunc() {\n")
	for i := 0; i < 50; i++ {
		sb.WriteString("\tx := " + strings.Repeat("a", 20) + "\n")
	}
	sb.WriteString("}\n")

	chunks := ASTChunker([]byte(sb.String()), golang.GetLanguage())
	if len(chunks) != 1 {
		t.Errorf("expected 1 chunk for single function, got %d", len(chunks))
	}
}

func TestASTChunkerEmptyInput(t *testing.T) {
	chunks := ASTChunker([]byte("package main\n"), golang.GetLanguage())
	if len(chunks) != 0 {
		t.Errorf("expected 0 chunks for code with no functions, got %d", len(chunks))
	}
}

func TestASTChunkerNilLanguage(t *testing.T) {
	// Passing nil language should not panic
	chunks := ASTChunker([]byte("func foo() {}"), nil)
	// tree-sitter with nil language may panic or return nil — just ensure no crash
	_ = chunks
}
