package main

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
)

func TestDiscoveryFailures(t *testing.T) {
	t.Parallel()

	unlisted, err := discoveryFailures(nil)
	if err != nil || unlisted != nil {
		t.Fatalf("nil: got %v, %v", unlisted, err)
	}

	other := errors.New("connection refused")

	_, err = discoveryFailures(other)
	if !errors.Is(err, other) {
		t.Fatalf("other error not returned: %v", err)
	}

	unlisted, err = discoveryFailures(&discovery.ErrGroupDiscoveryFailed{Groups: map[schema.GroupVersion]error{
		{Group: "metrics.k8s.io", Version: "v1beta1"}: errors.New("503"),
	}})
	if err != nil {
		t.Fatal(err)
	}

	if len(unlisted) != 1 || unlisted[0].name != "*.metrics.k8s.io" {
		t.Fatalf("got %+v", unlisted)
	}
}

func TestReportUnlisted(t *testing.T) {
	t.Parallel()

	unlisted := []unlistedType{
		{name: "objectstores.barmancloud.cnpg.io", err: errors.New("forbidden")},
		{name: "*.metrics.k8s.io", err: errors.New("503")},
	}

	tests := []struct {
		name       string
		allowed    []string
		strict     bool
		quiet      bool
		wantErr    bool
		wantOut    []string
		notWantOut []string
	}{
		{name: "warn only", wantOut: []string{"2 resource types", "objectstores.barmancloud.cnpg.io: forbidden", "*.metrics.k8s.io: 503"}},
		{name: "strict", strict: true, wantErr: true},
		{
			name: "strict, one allowed", strict: true, allowed: []string{"*.metrics.k8s.io"}, wantErr: true,
			wantOut: []string{"*.metrics.k8s.io (allowed by --allow-unlisted)"},
		},
		{name: "strict, all allowed", strict: true, allowed: []string{"*.metrics.k8s.io", "*.cnpg.io"}},
		{
			name: "quiet hides allowed", strict: true, quiet: true, allowed: []string{"*.metrics.k8s.io"}, wantErr: true,
			wantOut: []string{"objectstores"}, notWantOut: []string{"metrics"},
		},
		{name: "quiet, all allowed: silent", quiet: true, allowed: []string{"*"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			err := reportUnlisted(&out, slices.Clone(unlisted), tt.allowed, tt.strict, tt.quiet)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}

			for _, want := range tt.wantOut {
				if !strings.Contains(out.String(), want) {
					t.Errorf("output lacks %q:\n%s", want, out.String())
				}
			}

			for _, notWant := range tt.notWantOut {
				if strings.Contains(out.String(), notWant) {
					t.Errorf("output contains %q:\n%s", notWant, out.String())
				}
			}

			if tt.quiet && len(tt.wantOut) == 0 && out.Len() > 0 {
				t.Errorf("want no output, got:\n%s", out.String())
			}
		})
	}

	var out bytes.Buffer

	err := reportUnlisted(&out, nil, nil, true, false)
	if err != nil || out.Len() > 0 {
		t.Fatalf("no unlisted types: got %v, %q", err, out.String())
	}
}

func TestValidateAllowUnlisted(t *testing.T) {
	t.Parallel()

	err := validateAllowUnlisted([]string{"*.metrics.k8s.io", "endpoints"})
	if err != nil {
		t.Fatal(err)
	}

	err = validateAllowUnlisted([]string{"["})
	if err == nil {
		t.Fatal("invalid glob accepted")
	}
}
