// Package storage provides object storage backends (S3, filesystem, cached)
// used by the offline index builder and connectors.
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// safeJoin resolves rel under root and rejects absolute paths, null bytes, or
// any traversal escaping root.
func safeJoin(root, rel string) (string, error) {
	if strings.ContainsRune(rel, 0) {
		return "", errors.New("invalid path: contains null byte")
	}
	if filepath.IsAbs(rel) {
		return "", fmt.Errorf("invalid path %q: must be relative", rel)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("abs root: %w", err)
	}
	absTarget, err := filepath.Abs(filepath.Join(absRoot, rel))
	if err != nil {
		return "", fmt.Errorf("abs path: %w", err)
	}
	r, err := filepath.Rel(absRoot, absTarget)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes storage root", rel)
	}
	return absTarget, nil
}

// writeAtomicFile writes reader to a temp file in the target directory and
// renames it into place so concurrent readers never observe partial files.
func writeAtomicFile(fullPath string, reader io.Reader) (int64, error) {
	dir := filepath.Dir(fullPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, fmt.Errorf("mkdir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return 0, fmt.Errorf("create temp: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	n, copyErr := io.Copy(tmp, reader)
	closeErr := tmp.Close()
	if copyErr != nil {
		return 0, fmt.Errorf("write: %w", copyErr)
	}
	if closeErr != nil {
		return 0, fmt.Errorf("close: %w", closeErr)
	}
	if err := os.Rename(tmpPath, fullPath); err != nil {
		return 0, fmt.Errorf("rename: %w", err)
	}
	cleanup = false
	return n, nil
}

// IndexStore abstracts index segment storage (S3, local FS, etc.)
type IndexStore interface {
	// Upload writes an index segment to durable storage.
	Upload(ctx context.Context, path string, reader io.Reader) error
	// Download fetches an index segment.
	Download(ctx context.Context, path string) (io.ReadCloser, error)
	// List returns all segment paths under a prefix.
	List(ctx context.Context, prefix string) ([]string, error)
	// Delete removes a segment.
	Delete(ctx context.Context, path string) error
}

// FSStore implements IndexStore backed by the local filesystem.
// Useful for development, testing, and single-node deployments.
type FSStore struct {
	root string
}

// NewFSStore creates a filesystem-backed index store rooted at the given directory.
func NewFSStore(root string) (*FSStore, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir root: %w", err)
	}
	return &FSStore{root: root}, nil
}

func (fs *FSStore) Upload(_ context.Context, path string, reader io.Reader) error {
	fullPath, err := safeJoin(fs.root, path)
	if err != nil {
		return err
	}
	_, err = writeAtomicFile(fullPath, reader)
	return err
}

func (fs *FSStore) Download(_ context.Context, path string) (io.ReadCloser, error) {
	fullPath, err := safeJoin(fs.root, path)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(fullPath)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	return f, nil
}

func (fs *FSStore) List(_ context.Context, prefix string) ([]string, error) {
	searchDir, err := safeJoin(fs.root, prefix)
	if err != nil {
		return nil, err
	}
	var paths []string
	err = filepath.Walk(searchDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			rel, _ := filepath.Rel(fs.root, path)
			paths = append(paths, rel)
		}
		return nil
	})
	if os.IsNotExist(err) {
		return nil, nil
	}
	return paths, err
}

func (fs *FSStore) Delete(_ context.Context, path string) error {
	fullPath, err := safeJoin(fs.root, path)
	if err != nil {
		return err
	}
	return os.Remove(fullPath)
}

// CachedStore wraps an IndexStore with a local filesystem cache.
// Downloads are cached on first access; subsequent reads come from disk.
type CachedStore struct {
	remote   IndexStore
	cacheDir string
}

// NewCachedStore creates a caching wrapper around any IndexStore.
func NewCachedStore(remote IndexStore, cacheDir string) (*CachedStore, error) {
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir cache: %w", err)
	}
	return &CachedStore{remote: remote, cacheDir: cacheDir}, nil
}

func (c *CachedStore) Upload(ctx context.Context, path string, reader io.Reader) error {
	if cachePath, err := safeJoin(c.cacheDir, path); err == nil {
		_ = os.Remove(cachePath)
	}
	return c.remote.Upload(ctx, path, reader)
}

func (c *CachedStore) Download(ctx context.Context, path string) (io.ReadCloser, error) {
	cachePath, err := safeJoin(c.cacheDir, path)
	if err != nil {
		return nil, err
	}

	// Check cache
	if f, err := os.Open(cachePath); err == nil {
		return f, nil
	}

	// Cache miss — download from remote
	rc, err := c.remote.Download(ctx, path)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	// Write atomically to cache so concurrent readers never observe partial files.
	if _, err := writeAtomicFile(cachePath, rc); err != nil {
		return nil, fmt.Errorf("write cache: %w", err)
	}

	// Return from cache
	return os.Open(cachePath)
}

func (c *CachedStore) List(ctx context.Context, prefix string) ([]string, error) {
	return c.remote.List(ctx, prefix)
}

func (c *CachedStore) Delete(ctx context.Context, path string) error {
	cachePath, err := safeJoin(c.cacheDir, path)
	if err != nil {
		return err
	}
	_ = os.Remove(cachePath)
	return c.remote.Delete(ctx, path)
}
