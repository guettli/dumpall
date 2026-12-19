package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// metricLastSuccess is carried over from the previous metrics file when a
// run fails, so an alert can tell how old the last good dump is.
const metricLastSuccess = "dumpall_last_success_timestamp_seconds"

// withMetrics runs run and, with --metrics-file, writes the outcome as a
// node-exporter textfile (Prometheus text format). Invalid flag values count
// as failed runs too: a scheduled dump with broken flags must alert. (Unknown
// flags and arguments fail in cobra, before RunE: no file is written, the
// staleness alert catches them.)
func withMetrics(opts *options, run func() error) error {
	if opts.metricsFile == "" {
		return run()
	}

	err := checkMetricsFileOutsideOutDir(opts.metricsFile, opts.outputDir)
	if err != nil {
		// Writing it would put a non-YAML file into the out-dir, which
		// --clean-out-dir then refuses to remove.
		return err
	}

	start := time.Now()
	err = run()

	writeErr := writeMetricsFile(opts.metricsFile, metricsOf(opts, start, time.Now(), err))
	if writeErr != nil {
		return errors.Join(err, fmt.Errorf("--metrics-file: %w", writeErr))
	}

	return err
}

// checkMetricsFileOutsideOutDir fails if the metrics file is in the out-dir.
func checkMetricsFileOutsideOutDir(metricsFile, outDir string) error {
	absFile, err := filepath.Abs(metricsFile)
	if err != nil {
		return fmt.Errorf("--metrics-file: %w", err)
	}

	absDir, err := filepath.Abs(outDir)
	if err != nil {
		return fmt.Errorf("--out-dir: %w", err)
	}

	rel, err := filepath.Rel(absDir, absFile)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("--metrics-file %s is in the out-dir %s: put it outside, the out-dir holds only the dump", metricsFile, outDir)
	}

	return nil
}

// runMetrics is the outcome of one run.
type runMetrics struct {
	labels         string
	end            time.Time
	duration       time.Duration
	success        bool
	resourceCounts map[string]int
	unlisted       int
}

func metricsOf(opts *options, start, end time.Time, err error) runMetrics {
	// Absolute: the same relative out-dir from two directories is two dumps.
	outDir, absErr := filepath.Abs(opts.outputDir)
	if absErr != nil {
		outDir = opts.outputDir
	}

	context := ""
	if opts.readYamlFrom == "" {
		context = contextName(opts.kubeconfig)
	}

	return runMetrics{
		labels:         fmt.Sprintf(`out_dir="%s",context="%s"`, escapeLabelValue(outDir), escapeLabelValue(context)),
		end:            end,
		duration:       end.Sub(start),
		success:        err == nil,
		resourceCounts: opts.resourceCounts,
		unlisted:       len(opts.unlisted),
	}
}

// render writes the metrics in the Prometheus text format. lastSuccess is
// the end of the last successful run (0: none known).
func (m runMetrics) render(lastSuccess float64) []byte {
	var b bytes.Buffer

	gauge := func(name, help, labels string, value float64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s{%s} %s\n",
			name, help, name, name, labels, strconv.FormatFloat(value, 'f', -1, 64))
	}

	success := 0.0
	if m.success {
		success = 1
		lastSuccess = float64(m.end.Unix())
	}

	gauge("dumpall_last_run_timestamp_seconds", "End of the last run of dumpall, as Unix time.", m.labels, float64(m.end.Unix()))
	gauge("dumpall_last_run_success", "1 if the last run of dumpall succeeded, 0 if it failed.", m.labels, success)
	gauge("dumpall_last_run_duration_seconds", "Duration of the last run of dumpall.", m.labels, m.duration.Seconds())

	// 0 if no run succeeded yet, so a staleness alert fires.
	gauge(metricLastSuccess, "End of the last successful run of dumpall, as Unix time (0: none yet).", m.labels, lastSuccess)

	if !m.success {
		return b.Bytes()
	}

	total := 0
	for _, n := range m.resourceCounts {
		total += n
	}

	gauge("dumpall_resources_written", "Resources written by the last successful run.", m.labels, float64(total))
	gauge("dumpall_unlisted_types", "Resource types the last successful run could not list (allowed by --allow-unlisted, or without --strict).", m.labels, float64(m.unlisted))

	kinds := make([]string, 0, len(m.resourceCounts))
	for kind := range m.resourceCounts {
		kinds = append(kinds, kind)
	}

	slices.Sort(kinds)

	if len(kinds) > 0 {
		b.WriteString("# HELP dumpall_resources Resources written by the last successful run, per kind.\n# TYPE dumpall_resources gauge\n")

		for _, kind := range kinds {
			fmt.Fprintf(&b, "dumpall_resources{%s,kind=\"%s\"} %d\n", m.labels, escapeLabelValue(kind), m.resourceCounts[kind])
		}
	}

	return b.Bytes()
}

// writeMetricsFile writes the metrics atomically (temp file and rename), so
// the node-exporter never reads a half-written file.
func writeMetricsFile(path string, m runMetrics) error {
	data := m.render(previousLastSuccess(path, m.labels))

	err := os.MkdirAll(filepath.Dir(path), 0o755)
	if err != nil {
		return fmt.Errorf("creating directory: %w", err)
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return fmt.Errorf("creating temp file: %w", err)
	}

	defer os.Remove(tmp.Name())

	_, err = tmp.Write(data)
	if err != nil {
		tmp.Close()

		return fmt.Errorf("writing %s: %w", tmp.Name(), err)
	}

	// CreateTemp makes it 0600; the node-exporter runs as another user.
	err = tmp.Chmod(0o644)
	if err != nil {
		tmp.Close()

		return fmt.Errorf("chmod %s: %w", tmp.Name(), err)
	}

	err = tmp.Close()
	if err != nil {
		return fmt.Errorf("closing %s: %w", tmp.Name(), err)
	}

	err = os.Rename(tmp.Name(), path)
	if err != nil {
		return fmt.Errorf("renaming to %s: %w", path, err)
	}

	return nil
}

// previousLastSuccess reads metricLastSuccess with these labels from an
// existing metrics file; 0 if there is none. Another out-dir or context is
// another dump: its time is not carried over.
func previousLastSuccess(path, labels string) float64 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}

	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, metricLastSuccess+"{"+labels+"} ") {
			continue
		}

		fields := strings.Fields(line)

		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil {
			return v
		}
	}

	return 0
}

// escapeLabelValue escapes a label value of the Prometheus text format.
func escapeLabelValue(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}
