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

// secretCopyAnnotations hold a full copy of the object, Secret values
// included, written by apply tools (the same list as kubenorm's redaction).
var secretCopyAnnotations = []string{
	lastAppliedAnnotation,             // kubectl apply
	"objectset.rio.cattle.io/applied", // Fleet, Rancher (Wrangler apply)
	"kapp.k14s.io/original",           // kapp
}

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

// stripLastApplied removes the annotations of a Secret that hold a copy of
// it (secretCopyAnnotations). kubectl apply, Fleet and kapp store the whole
// manifest there, including the secret values in plaintext. Encrypting
// data/stringData (SOPS) would not protect them, and the annotations are no
// part of the desired state.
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

	for _, key := range secretCopyAnnotations {
		delete(annotations, key)
	}

	if len(annotations) == 0 {
		delete(metadata, "annotations")
	}
}

// Temp dirs may contain plaintext secrets (diff -s). Deferred RemoveAll does
// not run on Ctrl-C, so the dirs are registered and removed by a signal
// handler, too. The handler is only active while temp dirs exist.
var tempDirs = struct {
	mu      sync.Mutex
	dirs    map[string]struct{}
	signals chan os.Signal
}{dirs: map[string]struct{}{}}

// writeGate keeps the signal handler from removing a temp dir while a worker
// writes into it: MkdirAll in the worker would create it again. Writers hold
// the read lock, the handler takes the write lock and sets shuttingDown, so
// later writes fail instead of re-creating removed dirs.
var (
	writeGate    sync.RWMutex
	shuttingDown bool
)

var errShuttingDown = errors.New("interrupted")

// beginWrite must be called before creating files or dirs of a dump. If it
// returns nil, the caller must call writeGate.RUnlock when done.
func beginWrite() error {
	writeGate.RLock()

	if shuttingDown {
		writeGate.RUnlock()

		return errShuttingDown
	}

	return nil
}

// makeTempDir creates a temp dir (0700) and returns a function that removes it.
func makeTempDir(pattern string) (string, func(), error) {
	dir, err := os.MkdirTemp("", pattern)
	if err != nil {
		return "", nil, fmt.Errorf("failed to create temp dir: %w", err)
	}

	tempDirs.mu.Lock()
	tempDirs.dirs[dir] = struct{}{}

	if tempDirs.signals == nil {
		tempDirs.signals = make(chan os.Signal, 1)
		signal.Notify(tempDirs.signals, os.Interrupt, syscall.SIGTERM)

		go handleSignal(tempDirs.signals)
	}
	tempDirs.mu.Unlock()

	remove := func() {
		tempDirs.mu.Lock()
		delete(tempDirs.dirs, dir)

		if len(tempDirs.dirs) == 0 && tempDirs.signals != nil {
			signal.Stop(tempDirs.signals)
			close(tempDirs.signals)
			tempDirs.signals = nil
		}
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

// handleSignal removes the temp dirs, then dies from the signal like the
// default handler would. Exiting with 130 instead would make a shell loop
// around dumpall continue after Ctrl-C.
func handleSignal(signals chan os.Signal) {
	sig, ok := <-signals
	if !ok {
		return
	}

	writeGate.Lock()
	shuttingDown = true

	removeAllTempDirs()
	writeGate.Unlock()

	signal.Reset(sig)

	p, err := os.FindProcess(os.Getpid())
	if err == nil {
		err = p.Signal(sig)
	}

	if err != nil { // Windows can't send signals to itself.
		os.Exit(130)
	}

	select {} // The signal ends the process.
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
