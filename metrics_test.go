package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteMetricsFile_SuccessThenFailure(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "metrics", "dumpall.prom") // the directory is created
	end := time.Unix(1700000000, 0)
	outDir := filepath.Join(dir, `out"x`)
	opts := &options{outputDir: outDir, kubeconfig: &kubeconfigOptions{context: "prod"}}
	opts.resourceCounts = map[string]int{"ConfigMap": 2, "Deployment.apps": 1}
	labels := fmt.Sprintf(`out_dir="%s",context="prod"`, escapeLabelValue(outDir))

	err := writeMetricsFile(path, metricsOf(opts, end.Add(-3*time.Second), end, nil))
	if err != nil {
		t.Fatal(err)
	}

	got := readFile(t, path)
	for _, want := range []string{
		"dumpall_last_run_success{" + labels + "} 1",
		"dumpall_last_run_timestamp_seconds{" + labels + "} 1700000000",
		"dumpall_last_success_timestamp_seconds{" + labels + "} 1700000000",
		"dumpall_last_run_duration_seconds{" + labels + "} 3",
		"dumpall_resources_written{" + labels + "} 3",
		"dumpall_resources{" + labels + `,kind="ConfigMap"} 2`,
		"dumpall_resources{" + labels + `,kind="Deployment.apps"} 1`,
		"dumpall_unlisted_types{" + labels + "} 0",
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
		"dumpall_last_run_success{" + labels + "} 0",
		"dumpall_last_run_timestamp_seconds{" + labels + "} 1700003600",
		"dumpall_last_success_timestamp_seconds{" + labels + "} 1700000000",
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

	// Another context is another dump: no carry-over.
	other := &options{outputDir: outDir, kubeconfig: &kubeconfigOptions{context: "staging"}}

	err = writeMetricsFile(path, metricsOf(other, later, later, errors.New("boom")))
	if err != nil {
		t.Fatal(err)
	}

	if got := readFile(t, path); !strings.Contains(got, `context="staging"} 0`+"\n") || strings.Contains(got, "1700000000") {
		t.Errorf("last success of another context carried over:\n%s", got)
	}
}

func TestWriteMetricsFile_FirstRunFails(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "dumpall.prom")
	now := time.Unix(1700000000, 0)

	err := writeMetricsFile(path, metricsOf(&options{outputDir: "out", readYamlFrom: "x"}, now, now, errors.New("boom")))
	if err != nil {
		t.Fatal(err)
	}

	// 0, so a staleness alert fires.
	if got := readFile(t, path); !strings.Contains(got, metricLastSuccess+"{") || !strings.Contains(got, `context=""} 0`+"\n") {
		t.Errorf("want %s 0:\n%s", metricLastSuccess, got)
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

func TestCheckMetricsFileOutsideOutDir(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		file, dir string
		ok        bool
	}{
		{"out/dumpall.prom", "out", false},
		{"out/sub/dumpall.prom", "out/", false},
		{"dumpall.prom", "out", true},
		{"out-metrics/dumpall.prom", "out", true},
		{"../dumpall.prom", "out", true},
		{"/var/lib/node-exporter/dumpall.prom", "/srv/dump", true},
	} {
		err := checkMetricsFileOutsideOutDir(tc.file, tc.dir)
		if (err == nil) != tc.ok {
			t.Errorf("file %s, out-dir %s: got %v, want ok=%v", tc.file, tc.dir, err, tc.ok)
		}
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
