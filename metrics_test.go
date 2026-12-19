package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteMetricsFile_SuccessThenFailure(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "dumpall.prom")
	end := time.Unix(1700000000, 0)
	opts := &options{outputDir: `out"x`, kubeconfig: &kubeconfigOptions{context: "prod"}}
	opts.resourceCounts = map[string]int{"ConfigMap": 2, "Deployment.apps": 1}

	err := writeMetricsFile(path, metricsOf(opts, end.Add(-3*time.Second), end, nil))
	if err != nil {
		t.Fatal(err)
	}

	got := readFile(t, path)
	for _, want := range []string{
		`dumpall_last_run_success{out_dir="out\"x",context="prod"} 1`,
		`dumpall_last_run_timestamp_seconds{out_dir="out\"x",context="prod"} 1700000000`,
		`dumpall_last_success_timestamp_seconds{out_dir="out\"x",context="prod"} 1700000000`,
		`dumpall_last_run_duration_seconds{out_dir="out\"x",context="prod"} 3`,
		`dumpall_resources_total{out_dir="out\"x",context="prod"} 3`,
		`dumpall_resources{out_dir="out\"x",context="prod",kind="ConfigMap"} 2`,
		`dumpall_resources{out_dir="out\"x",context="prod",kind="Deployment.apps"} 1`,
		`dumpall_unlisted_types{out_dir="out\"x",context="prod"} 0`,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if info.Mode().Perm() != 0o644 {
		t.Errorf("mode %v, want 0644 (the node-exporter runs as another user)", info.Mode().Perm())
	}

	// A failed run keeps the time of the last success, and drops the counts.
	later := end.Add(time.Hour)

	err = writeMetricsFile(path, metricsOf(opts, later, later, errors.New("boom")))
	if err != nil {
		t.Fatal(err)
	}

	got = readFile(t, path)
	for _, want := range []string{
		`dumpall_last_run_success{out_dir="out\"x",context="prod"} 0`,
		`dumpall_last_run_timestamp_seconds{out_dir="out\"x",context="prod"} 1700003600`,
		`dumpall_last_success_timestamp_seconds{out_dir="out\"x",context="prod"} 1700000000`,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}

	if strings.Contains(got, "dumpall_resources") {
		t.Errorf("failed run: counts of an incomplete dump written:\n%s", got)
	}

	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 1 {
		t.Errorf("temp files left behind: %v", entries)
	}
}

func TestWriteMetricsFile_FirstRunFails(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "dumpall.prom")
	now := time.Unix(1700000000, 0)

	err := writeMetricsFile(path, metricsOf(&options{outputDir: "out"}, now, now, errors.New("boom")))
	if err != nil {
		t.Fatal(err)
	}

	if got := readFile(t, path); strings.Contains(got, metricLastSuccess) {
		t.Errorf("no success yet, want no %s:\n%s", metricLastSuccess, got)
	}
}

func TestWithMetrics_ValidationErrorIsAFailedRun(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "dumpall.prom")
	cmd := buildRootCmd()
	cmd.SetArgs([]string{"--metrics-file", path, "-l", "tier in (", "-o", filepath.Join(t.TempDir(), "out")})
	cmd.SetOut(&strings.Builder{})
	cmd.SetErr(&strings.Builder{})

	if cmd.Execute() == nil {
		t.Fatal("invalid --selector accepted")
	}

	if got := readFile(t, path); !strings.Contains(got, "dumpall_last_run_success{") || !strings.Contains(got, "} 0\n") {
		t.Fatalf("want a failed run in the metrics file, got:\n%s", got)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	return string(b)
}
