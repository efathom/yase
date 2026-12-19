package pipeline

import (
	"context"
	"fmt"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// HookEvent defines the lifecycle events where WASM plugins can be invoked.
type HookEvent string

const (
	PostChunk HookEvent = "PostChunk"
	PreEmbed  HookEvent = "PreEmbed"
	PreIndex  HookEvent = "PreIndex"
)

type pluginInstance struct {
	mu  sync.Mutex
	mod api.Module
}

// WasmEngine manages embedded WASM plugin execution with zero IPC latency.
// Plugins execute inside Go's process memory in sandboxed linear memory.
type WasmEngine struct {
	runtime wazero.Runtime
	plugins map[HookEvent][]*pluginInstance
	mu      sync.RWMutex
}

// NewWasmEngine creates a new WASM runtime for plugin management.
func NewWasmEngine(ctx context.Context) *WasmEngine {
	rcfg := wazero.NewRuntimeConfig().WithCloseOnContextDone(true)
	return &WasmEngine{
		runtime: wazero.NewRuntimeWithConfig(ctx, rcfg),
		plugins: make(map[HookEvent][]*pluginInstance),
	}
}

// LoadPlugin compiles and instantiates a sandboxed WASM module for the given hook event.
// The module must export: memory, malloc, and extract_metadata.
func (w *WasmEngine) LoadPlugin(ctx context.Context, wasmBytes []byte, event HookEvent) error {
	mod, err := w.runtime.Instantiate(ctx, wasmBytes)
	if err != nil {
		return fmt.Errorf("wasm instantiate: %w", err)
	}

	// Verify required exports
	if mod.Memory() == nil {
		_ = mod.Close(ctx)
		return fmt.Errorf("WASM module missing required export: memory")
	}
	if mod.ExportedFunction("extract_metadata") == nil {
		_ = mod.Close(ctx)
		return fmt.Errorf("WASM module missing required export: extract_metadata")
	}
	if mod.ExportedFunction("malloc") == nil {
		_ = mod.Close(ctx)
		return fmt.Errorf("WASM module missing required export: malloc")
	}

	w.mu.Lock()
	w.plugins[event] = append(w.plugins[event], &pluginInstance{mod: mod})
	w.mu.Unlock()
	return nil
}

// ExecuteHooks runs all plugins registered for the given event, chaining their
// outputs. Uses linear memory interop: allocate in WASM → write Go string →
// call extract_metadata → read result back → free both allocations.
func (w *WasmEngine) ExecuteHooks(ctx context.Context, event HookEvent, chunkText string) (string, error) {
	w.mu.RLock()
	modules := append([]*pluginInstance(nil), w.plugins[event]...)
	w.mu.RUnlock()

	processedText := chunkText

	for _, inst := range modules {
		var err error
		processedText, err = inst.execute(ctx, processedText)
		if err != nil {
			return "", err
		}
	}

	return processedText, nil
}

// execute serializes access to a single wazero api.Module instance because
// module linear memory and stack globals are not concurrency-safe.
func (p *pluginInstance) execute(ctx context.Context, input string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	mod := p.mod
	mem := mod.Memory()
	malloc := mod.ExportedFunction("malloc")
	free := mod.ExportedFunction("free")
	extractFn := mod.ExportedFunction("extract_metadata")

	if mem == nil || extractFn == nil || malloc == nil {
		return input, nil
	}

	textBytes := []byte(input)
	textLen := uint64(len(textBytes))

	// 1. Allocate memory inside the WASM sandbox
	allocRes, err := malloc.Call(ctx, textLen)
	if err != nil {
		return "", fmt.Errorf("wasm malloc: %w", err)
	}
	if len(allocRes) == 0 {
		return "", fmt.Errorf("wasm malloc returned no pointer")
	}
	ptr := allocRes[0]
	var newPtr uint32
	var hasNewPtr bool
	defer func() {
		if free != nil {
			freeCtx := context.WithoutCancel(ctx)
			_, _ = free.Call(freeCtx, ptr)
			if hasNewPtr && uint32(ptr) != newPtr {
				_, _ = free.Call(freeCtx, uint64(newPtr))
			}
		}
	}()

	// 2. Write Go string into WASM linear memory
	if !mem.Write(uint32(ptr), textBytes) {
		return "", fmt.Errorf("failed to write to WASM memory space")
	}

	// 3. Execute the hook (e.g., NER, PII redaction)
	res, err := extractFn.Call(ctx, ptr, textLen)
	if err != nil {
		return "", fmt.Errorf("wasm extract_metadata: %w", err)
	}
	if len(res) == 0 {
		return "", fmt.Errorf("wasm extract_metadata returned no result")
	}

	// 4. Read result from WASM memory
	// ABI: returns packed 64-bit uint (pointer << 32 | size)
	newPtr = uint32(res[0] >> 32)
	newSize := uint32(res[0] & 0xFFFFFFFF)
	hasNewPtr = true

	outBytes, ok := mem.Read(newPtr, newSize)
	if !ok {
		return "", fmt.Errorf("failed to read WASM result memory")
	}
	return string(outBytes), nil
}

// Close shuts down the WASM runtime and all loaded modules.
func (w *WasmEngine) Close(ctx context.Context) error {
	return w.runtime.Close(ctx)
}
