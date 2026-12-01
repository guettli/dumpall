package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
)

const lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

// fileMode and dirMode: a dump with --dump-secrets contains plaintext
// secrets, so only the owner may read it.
func (o *options) fileMode() os.FileMode {
	if o.dumpSecrets {
		return 0o600
	}

	return 0o644
}

func (o *options) dirMode() os.FileMode {
	if o.dumpSecrets {
		return 0o700
	}

	return 0o755
}

// stripLastApplied removes the last-applied-configuration annotation of a
// Secret. kubectl apply stores the whole manifest there, including the
// secret values in plaintext. Encrypting data/stringData (SOPS) would not
// protect them, and the annotation is no part of the desired state.
func stripLastApplied(obj map[string]any) {
	if obj["kind"] != kindSecret {
		return
	}

	metadata, ok := obj["metadata"].(map[string]any)
	if !ok {
		return
	}

	annotations, ok := metadata["annotations"].(map[string]any)
	if !ok {
		return
	}

	delete(annotations, lastAppliedAnnotation)

	if len(annotations) == 0 {
		delete(metadata, "annotations")
	}
}

// Temp dirs may contain plaintext secrets (diff -s). Deferred RemoveAll does
// not run on Ctrl-C, so the dirs are registered and removed by the signal
// handler, too.
var tempDirs = struct {
	mu   sync.Mutex
	dirs map[string]struct{}
}{dirs: map[string]struct{}{}}

// makeTempDir creates a temp dir (0700) and returns a function that removes it.
func makeTempDir(pattern string) (string, func(), error) {
	dir, err := os.MkdirTemp("", pattern)
	if err != nil {
		return "", nil, fmt.Errorf("failed to create temp dir: %w", err)
	}

	tempDirs.mu.Lock()
	tempDirs.dirs[dir] = struct{}{}
	tempDirs.mu.Unlock()

	remove := func() {
		tempDirs.mu.Lock()
		delete(tempDirs.dirs, dir)
		tempDirs.mu.Unlock()

		_ = os.RemoveAll(dir)
	}

	return dir, remove, nil
}

func removeAllTempDirs() {
	tempDirs.mu.Lock()
	defer tempDirs.mu.Unlock()

	for dir := range tempDirs.dirs {
		_ = os.RemoveAll(dir)
		delete(tempDirs.dirs, dir)
	}
}

// cleanupTempDirsOnSignal removes registered temp dirs on SIGINT/SIGTERM and
// exits like the default handler would (128+signal).
func cleanupTempDirsOnSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-ch

		removeAllTempDirs()

		code := 130
		if sig == syscall.SIGTERM {
			code = 143
		}

		os.Exit(code)
	}()
}

// warnOut receives security warnings; tests replace it.
var warnOut io.Writer = os.Stderr

// warnIfInGitWorktree warns if dir is (or will be) inside a git worktree:
// a plaintext secret dump there is one "git add ." away from being
// committed.
func warnIfInGitWorktree(dir string) {
	root, err := gitWorktreeRoot(dir)
	if err != nil || root == "" {
		return
	}

	fmt.Fprintf(warnOut, "Warning: --dump-secrets writes plaintext secrets to %s, which is inside the git worktree %s. Don't commit them unencrypted.\n", dir, root)
}

// gitWorktreeRoot returns the nearest parent of dir that contains .git
// (directory, or file for worktrees and submodules), or "" if none.
func gitWorktreeRoot(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("resolving %s: %w", dir, err)
	}

	for {
		_, err := os.Lstat(filepath.Join(abs, ".git"))
		if err == nil {
			return abs, nil
		}

		if !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("checking %s: %w", abs, err)
		}

		parent := filepath.Dir(abs)
		if parent == abs {
			return "", nil
		}

		abs = parent
	}
}
