package main

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func testService(namespace, name string, selector map[string]any) *unstructured.Unstructured {
	spec := map[string]any{"ports": []any{map[string]any{"port": int64(80)}}}
	if selector != nil {
		spec["selector"] = selector
	}

	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata":   map[string]any{"namespace": namespace, "name": name},
		"spec":       spec,
	}}
}

func testEndpoints(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Endpoints",
		"metadata":   map[string]any{"namespace": namespace, "name": name},
	}}
}

func TestGeneratedEndpointsFilter(t *testing.T) {
	t.Parallel()

	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{servicesGVR: "ServiceList"},
		testService("app", "web", map[string]any{"app": "web"}),
		testService("app", "external-db", nil),
		testService("app", "empty-selector", map[string]any{}),
		testService("default", "kubernetes", nil),
	)

	generated, err := generatedEndpointsFilter(client, "")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		namespace, name string
		want            bool
	}{
		{"app", "web", true},                 // Service with selector: endpoints controller
		{"app", "external-db", false},        // Service without selector: hand-written
		{"app", "empty-selector", false},     // empty selector selects nothing: hand-written
		{"app", "no-service", false},         // no Service (yet): hand-written
		{"other", "web", false},              // same name, other namespace
		{"default", "kubernetes", true},      // reconciled by the api-server
		{"kube-system", "kubernetes", false}, // only default/kubernetes is special
	}
	for _, tt := range tests {
		if got := generated(testEndpoints(tt.namespace, tt.name)); got != tt.want {
			t.Errorf("%s/%s: got %v, want %v", tt.namespace, tt.name, got, tt.want)
		}
	}
}

type recordingWarningHandler struct{ texts []string }

func (r *recordingWarningHandler) HandleWarningHeaderWithContext(_ context.Context, _ int, _ string, text string) {
	r.texts = append(r.texts, text)
}

func TestEndpointsDeprecationFilter(t *testing.T) {
	t.Parallel()

	rec := &recordingWarningHandler{}
	filter := endpointsDeprecationFilter{next: rec}

	filter.HandleWarningHeaderWithContext(context.Background(), 299, "-",
		"v1 Endpoints is deprecated in v1.33+; use discovery.k8s.io/v1 EndpointSlice")
	filter.HandleWarningHeaderWithContext(context.Background(), 299, "-", "v1 ComponentStatus is deprecated in v1.19+")

	if len(rec.texts) != 1 || rec.texts[0] != "v1 ComponentStatus is deprecated in v1.19+" {
		t.Fatalf("got %q", rec.texts)
	}
}
