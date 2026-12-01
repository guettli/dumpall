package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestWriteYAML_DumpSecretsRemovesLastAppliedAnnotation(t *testing.T) {
	t.Parallel()

	fixtureValue := "fixture-last-applied-target"
	obj := secretObject(fixtureValue)

	outFile := filepath.Join(t.TempDir(), "secret.yaml")

	err := writeYAML(outFile, obj, &options{quiet: true, dumpSecrets: true})
	if err != nil {
		t.Fatalf("writeYAML returned error: %v", err)
	}

	contentBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}

	content := string(contentBytes)

	if strings.Contains(content, lastAppliedAnnotation) {
		t.Fatalf("last-applied-configuration must be removed from Secrets:\n%s", content)
	}

	if strings.Count(content, fixtureValue) != 1 {
		t.Fatalf("secret value must appear exactly once (in data), got:\n%s", content)
	}

	if !strings.Contains(content, "other: keep-me") {
		t.Fatalf("other annotations must be kept:\n%s", content)
	}
}

func TestStripLastApplied_KeepsOtherKinds(t *testing.T) {
	t.Parallel()

	obj := map[string]any{
		testKindField: "ConfigMap",
	}

	annotations := map[string]any{lastAppliedAnnotation: "{}"}
	obj[fieldMetadata] = map[string]any{testAnnotField: annotations}

	stripLastApplied(obj)

	if _, ok := annotations[lastAppliedAnnotation]; !ok {
		t.Fatal("last-applied-configuration of a ConfigMap must be kept")
	}
}

func TestStripLastApplied_RemovesEmptyAnnotations(t *testing.T) {
	t.Parallel()

	metadata := map[string]any{
		testAnnotField: map[string]any{lastAppliedAnnotation: "{}"},
	}
	obj := map[string]any{testKindField: kindSecret, fieldMetadata: metadata}

	stripLastApplied(obj)

	if _, ok := metadata[testAnnotField]; ok {
		t.Fatalf("empty annotations must be removed, got %v", metadata)
	}
}

func TestProcessUnstructured_FileModes(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		dumpSecrets       bool
		wantFile, wantDir os.FileMode
	}{
		{dumpSecrets: false, wantFile: 0o644, wantDir: 0o755},
		{dumpSecrets: true, wantFile: 0o600, wantDir: 0o700},
	} {
		outDir := filepath.Join(t.TempDir(), "out")
		opts := &options{quiet: true, dumpSecrets: tc.dumpSecrets, outputDir: outDir}

		item := &unstructured.Unstructured{Object: secretObject("fixture-mode")}

		filePath, err := processUnstructured(item, true, opts)
		if err != nil {
			t.Fatal(err)
		}

		assertMode(t, filePath, tc.wantFile)
		assertMode(t, filepath.Dir(filePath), tc.wantDir)
		assertMode(t, outDir, tc.wantDir)
	}
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	// The umask may only remove bits, so compare against what it allows.
	if got := info.Mode().Perm(); got&^want != 0 {
		t.Errorf("%s: mode %o, want at most %o", path, got, want)
	}
}

func TestMakeTempDir_RemoveAllTempDirs(t *testing.T) {
	dir, remove, err := makeTempDir("dumpall-test-*")
	if err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}

	if info.Mode().Perm() != 0o700 {
		t.Errorf("temp dir mode %o, want 700", info.Mode().Perm())
	}

	tempDirs.mu.Lock()
	handlerActive := tempDirs.signals != nil
	tempDirs.mu.Unlock()

	if !handlerActive {
		t.Error("signal handler must be active while a temp dir exists")
	}

	removeAllTempDirs()

	_, err = os.Stat(dir)
	if !os.IsNotExist(err) {
		t.Fatalf("temp dir %s must be removed, stat err: %v", dir, err)
	}

	remove()

	tempDirs.mu.Lock()
	handlerActive = tempDirs.signals != nil
	tempDirs.mu.Unlock()

	if handlerActive {
		t.Error("signal handler must be stopped when no temp dir is left")
	}
}

func TestProcessUnstructured_FailsAfterShutdown(t *testing.T) {
	writeGate.Lock()
	shuttingDown = true
	writeGate.Unlock()

	t.Cleanup(func() {
		writeGate.Lock()
		shuttingDown = false
		writeGate.Unlock()
	})

	outDir := filepath.Join(t.TempDir(), "out")
	opts := &options{quiet: true, dumpSecrets: true, outputDir: outDir}
	item := &unstructured.Unstructured{Object: secretObject("fixture-shutdown")}

	_, err := processUnstructured(item, true, opts)
	if !errors.Is(err, errShuttingDown) {
		t.Fatalf("want errShuttingDown, got %v", err)
	}

	_, err = os.Stat(outDir)
	if !os.IsNotExist(err) {
		t.Fatalf("out dir must not be created after shutdown, stat err: %v", err)
	}
}

func TestGitWorktreeRoot(t *testing.T) {
	t.Parallel()

	repo := t.TempDir()

	err := os.Mkdir(filepath.Join(repo, ".git"), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	// The out dir does not exist yet: dumpall creates it.
	got, err := gitWorktreeRoot(filepath.Join(repo, "sub", "out"))
	if err != nil {
		t.Fatal(err)
	}

	if got != repo {
		t.Errorf("gitWorktreeRoot = %q, want %q", got, repo)
	}
}
