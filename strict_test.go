package main

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
)

func TestDiscoveryFailures(t *testing.T) {
	t.Parallel()

	unlisted, err := discoveryFailures(nil, nil)
	if err != nil || unlisted != nil {
		t.Fatalf("nil: got %v, %v", unlisted, err)
	}

	other := errors.New("connection refused")

	_, err = discoveryFailures(other, nil)
	if !errors.Is(err, other) {
		t.Fatalf("other error not returned: %v", err)
	}

	// metrics.k8s.io fails in two versions: reported once.
	// example.com: v1beta1 fails, but v1 works, nothing is missing.
	resourceList := []*meta.APIResourceList{
		{GroupVersion: "example.com/v1", APIResources: []meta.APIResource{{Name: "widgets", Kind: "Widget"}}},
	}

	unlisted, err = discoveryFailures(&discovery.ErrGroupDiscoveryFailed{Groups: map[schema.GroupVersion]error{
		{Group: "metrics.k8s.io", Version: "v1beta1"}: errors.New("503"),
		{Group: "metrics.k8s.io", Version: "v1"}:      errors.New("503"),
		{Group: "example.com", Version: "v1beta1"}:    errors.New("stale"),
	}}, resourceList)
	if err != nil {
		t.Fatal(err)
	}

	if len(unlisted) != 1 || unlisted[0].name != "*.metrics.k8s.io" || unlisted[0].group != "metrics.k8s.io" {
		t.Fatalf("got %+v", unlisted)
	}

	if !strings.Contains(unlisted[0].err.Error(), "metrics.k8s.io/v1: 503; metrics.k8s.io/v1beta1: 503") {
		t.Errorf("error lacks the versions: %v", unlisted[0].err)
	}
}

func TestUnlistedCovers(t *testing.T) {
	t.Parallel()

	item := func(apiVersion, kind string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion, "kind": kind}}
	}

	unlisted := []unlistedType{
		{name: "deployments.apps", group: "apps", kind: "Deployment"},
		{name: "*.metrics.k8s.io", group: "metrics.k8s.io"},
		{name: "configmaps", group: "", kind: "ConfigMap"},
	}

	tests := []struct {
		apiVersion, kind string
		want             bool
	}{
		{"apps/v1", "Deployment", true},
		{"apps/v1", "StatefulSet", false},
		{"metrics.k8s.io/v1beta1", "PodMetrics", true},
		{"v1", "ConfigMap", true},
		{"example.com/v1", "ConfigMap", false},
		{"v1", "Secret", false},
	}
	for _, tt := range tests {
		got := unlistedCovers(unlisted, item(tt.apiVersion, tt.kind))
		if got != tt.want {
			t.Errorf("%s %s: got %v, want %v", tt.apiVersion, tt.kind, got, tt.want)
		}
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
			wantOut: []string{"1 resource type could", "objectstores"}, notWantOut: []string{"metrics"},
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
