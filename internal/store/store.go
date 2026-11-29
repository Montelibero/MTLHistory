// Package store decouples the collectors from where their results go: a
// local directory (manual preparation) or a git branch (publishing).
package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/Montelibero/MTLHistory/internal/config"
)

// Reader gives access to the current state of the data directory.
type Reader interface {
	// ReadFile returns the content of a data-relative path and whether it exists.
	ReadFile(path string) ([]byte, bool, error)
}

// Plan is a result of a module that can be applied to a state.
type Plan interface {
	Module() string
	Message() string
	// Fresh reports whether the state already contains this plan's result
	// (for example published by another collector in the meantime).
	Fresh(read Reader) (bool, string, error)
	// Build returns the files (data-relative path → content) to write for the
	// given state. Paths starting with the same directory must be consistent.
	Build(read Reader) (map[string][]byte, error)
}

// Status is the outcome of Commit.
type Status string

const (
	StatusPublished Status = "published"
	StatusNoChange  Status = "no-changes"
	StatusSkipped   Status = "skipped"
)

// Committer applies a plan.
type Committer interface {
	Reader() (Reader, error)
	// Commit applies the plan. With force the plan is applied even if the
	// state already holds a result for the day (explicit operator request).
	Commit(ctx context.Context, plan Plan, force bool) (Status, error)
}

// FetchOptions tells a module what to collect.
type FetchOptions struct {
	// Force requests a full collection even if the result for today exists.
	Force bool
}

// Module is a data collection unit (accounts, trades).
type Module interface {
	Name() string
	// Fresh reports whether the state already holds the result for the UTC
	// date of now.
	Fresh(read Reader, now time.Time) (bool, string, error)
	// Fetch collects from Horizon. It may return both a plan holding partial
	// results and an error for the failed part.
	Fetch(ctx context.Context, read Reader, now time.Time, opts FetchOptions) (Plan, error)
}

// MemoryReader is a Reader over an in-memory map (for tests).
type MemoryReader map[string][]byte

// ReadFile implements Reader.
func (m MemoryReader) ReadFile(path string) ([]byte, bool, error) {
	b, ok := m[path]
	return b, ok, nil
}

// LocalStore writes into a directory. Files are replaced atomically.
type LocalStore struct {
	Dir    string
	Log    *slog.Logger
	Limits config.Limits
}

// NewLocalStore creates a store rooted at dir.
func NewLocalStore(dir string, limits config.Limits, log *slog.Logger) *LocalStore {
	return &LocalStore{Dir: dir, Log: log, Limits: limits}
}

// Reader implements Committer.
func (s *LocalStore) Reader() (Reader, error) { return dirReader{dir: s.Dir}, nil }

// Commit implements Committer.
func (s *LocalStore) Commit(ctx context.Context, plan Plan, force bool) (Status, error) {
	read := dirReader{dir: s.Dir}
	if !force {
		if fresh, why, err := plan.Fresh(read); err != nil {
			return "", err
		} else if fresh {
			s.Log.Info("result already present, skipping", "module", plan.Module(), "reason", why)
			return StatusSkipped, nil
		}
	}
	files, err := plan.Build(read)
	if err != nil {
		return "", err
	}
	if len(files) == 0 {
		return StatusNoChange, nil
	}
	// Only write files whose content differs from what is already on disk.
	paths := make([]string, 0, len(files))
	for p, b := range files {
		cur, ok, err := read.ReadFile(p)
		if err != nil {
			return "", err
		}
		if ok && bytes.Equal(cur, b) {
			continue
		}
		if err := CheckLimits(s.Log, s.Limits, p, int64(len(b))); err != nil {
			return "", err
		}
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		if err := writeFileAtomic(filepath.Join(s.Dir, filepath.FromSlash(p)), files[p]); err != nil {
			return "", err
		}
		s.Log.Info("file written", "path", p, "bytes", len(files[p]))
	}
	if len(paths) == 0 {
		return StatusNoChange, nil
	}
	return StatusPublished, nil
}

// CheckLimits warns when a file reaches WarnBytes and fails above MaxBytes.
func CheckLimits(log *slog.Logger, limits config.Limits, path string, size int64) error {
	if size >= limits.WarnBytes {
		log.Warn("file is large", "path", path, "bytes", size, "warn_bytes", limits.WarnBytes, "max_bytes", limits.MaxBytes)
	}
	if size > limits.MaxBytes {
		return fmt.Errorf("%s: %d bytes exceeds the limit of %d bytes and will not be written", path, size, limits.MaxBytes)
	}
	return nil
}

type dirReader struct{ dir string }

func (d dirReader) ReadFile(path string) ([]byte, bool, error) {
	b, err := os.ReadFile(filepath.Join(d.dir, filepath.FromSlash(path)))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

func writeFileAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
