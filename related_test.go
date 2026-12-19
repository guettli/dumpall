package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func obj(apiVersion, kind, namespace, name string, fields map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{}}
	maps.Copy(u.Object, fields)

	u.SetAPIVersion(apiVersion)
	u.SetKind(kind)
	u.SetName(name)

	if namespace != "" {
		u.SetNamespace(namespace)
	}

	return u
}

func fakeRelatedClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	listKinds := map[schema.GroupVersionResource]string{
		crdsGVR:                "CustomResourceDefinitionList",
		clusterRolesGVR:        "ClusterRoleList",
		clusterRoleBindingsGVR: "ClusterRoleBindingList",
		storageClassesGVR:      "StorageClassList",
		persistentVolumesGVR:   "PersistentVolumeList",
		ingressClassesGVR:      "IngressClassList",
		priorityClassesGVR:     "PriorityClassList",
		runtimeClassesGVR:      "RuntimeClassList",
		mutatingWebhooksGVR:    "MutatingWebhookConfigurationList",
		validatingWebhooksGVR:  "ValidatingWebhookConfigurationList",
		apiServicesGVR:         "APIServiceList",
		namespacesGVR:          "NamespaceList",
	}

	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, objects...)
}

func TestRelatedObjects(t *testing.T) {
	t.Parallel()

	refs := newRelatedRefs()
	for _, u := range []*unstructured.Unstructured{
		obj("example.com/v1", "Widget", "shop", "w", nil),
		obj("rbac.authorization.k8s.io/v1", "RoleBinding", "shop", "rb", map[string]any{
			"roleRef": map[string]any{"kind": "ClusterRole", "name": "view"},
		}),
		obj("v1", "PersistentVolumeClaim", "shop", "data", map[string]any{
			"spec": map[string]any{"storageClassName": "fast", "volumeName": "pv-1"},
		}),
		obj("networking.k8s.io/v1", "Ingress", "shop", "web", map[string]any{
			"spec": map[string]any{"ingressClassName": "nginx"},
		}),
		obj("batch/v1", "CronJob", "shop", "cj", map[string]any{
			"spec": map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{"template": map[string]any{
				"spec": map[string]any{"priorityClassName": "high", "runtimeClassName": "gvisor"},
			}}}},
		}),
		obj("apps/v1", "StatefulSet", "shop", "db", map[string]any{
			"spec": map[string]any{"volumeClaimTemplates": []any{
				map[string]any{"spec": map[string]any{"storageClassName": "slow"}},
			}},
		}),
		obj("v1", "Pod", "shop", "p", map[string]any{
			"spec": map[string]any{"priorityClassName": "dangling"},
		}),
	} {
		refs.observe(u, true)
	}

	client := fakeRelatedClient(
		obj("apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "widgets.example.com", map[string]any{
			"spec": map[string]any{"group": "example.com", "names": map[string]any{"kind": "Widget"}},
		}),
		obj("apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "gadgets.example.com", map[string]any{
			"spec": map[string]any{"group": "example.com", "names": map[string]any{"kind": "Gadget"}},
		}),
		obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "view", nil),
		obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "operator", nil),
		obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "unrelated", nil),
		obj("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "shop-operator", map[string]any{
			"subjects": []any{map[string]any{"kind": "ServiceAccount", "name": "op", "namespace": "shop"}},
			"roleRef":  map[string]any{"kind": "ClusterRole", "name": "operator"},
		}),
		obj("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "other", map[string]any{
			"subjects": []any{map[string]any{"kind": "ServiceAccount", "name": "op", "namespace": "other"}},
			"roleRef":  map[string]any{"kind": "ClusterRole", "name": "unrelated"},
		}),
		obj("storage.k8s.io/v1", "StorageClass", "", "fast", nil),
		obj("storage.k8s.io/v1", "StorageClass", "", "slow", nil),
		obj("v1", "PersistentVolume", "", "pv-1", nil),
		obj("networking.k8s.io/v1", "IngressClass", "", "nginx", nil),
		obj("scheduling.k8s.io/v1", "PriorityClass", "", "high", nil),
		obj("node.k8s.io/v1", "RuntimeClass", "", "gvisor", nil),
		obj("admissionregistration.k8s.io/v1", "ValidatingWebhookConfiguration", "", "shop-webhook", map[string]any{
			"webhooks": []any{map[string]any{"clientConfig": map[string]any{"service": map[string]any{"namespace": "shop", "name": "wh"}}}},
		}),
		obj("admissionregistration.k8s.io/v1", "MutatingWebhookConfiguration", "", "other-webhook", map[string]any{
			"webhooks": []any{map[string]any{"clientConfig": map[string]any{"service": map[string]any{"namespace": "other", "name": "wh"}}}},
		}),
		obj("apiregistration.k8s.io/v1", "APIService", "", "v1beta1.metrics.shop", map[string]any{
			"spec": map[string]any{"service": map[string]any{"namespace": "shop", "name": "metrics"}},
		}),
	)

	objs, unlisted, err := refs.relatedObjects(client)
	if err != nil {
		t.Fatal(err)
	}

	if len(unlisted) != 0 {
		t.Fatalf("unexpected unlisted types: %v", unlisted)
	}

	got := make([]string, 0, len(objs))
	for _, o := range objs {
		got = append(got, o.GetKind()+"/"+o.GetName())
	}

	slices.Sort(got)

	want := []string{
		"APIService/v1beta1.metrics.shop",
		"ClusterRole/operator",
		"ClusterRole/view",
		"ClusterRoleBinding/shop-operator",
		"CustomResourceDefinition/widgets.example.com",
		"IngressClass/nginx",
		"PersistentVolume/pv-1",
		"PriorityClass/high",
		"RuntimeClass/gvisor",
		"StorageClass/fast",
		"StorageClass/slow",
		"ValidatingWebhookConfiguration/shop-webhook",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
}

func TestRelatedSkip(t *testing.T) {
	t.Parallel()

	opts := finalizedOpts(t, &options{namespacesCSV: "shop", kindFilterCSV: "Widget", nameRegex: "^w$", skipOwned: true})

	if got := relatedSkip(obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "view", nil), opts).Reason; got != "" {
		t.Errorf("selection filters must not drop related resources, got %q", got)
	}

	excluded := obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "view", nil)
	excluded.SetLabels(map[string]string{excludeLabel: "true"})

	if got := relatedSkip(excluded, opts).Reason; got != skipReasonExcludeLabel {
		t.Errorf("exclude label: got %q", got)
	}

	aggregated := obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "admin", map[string]any{
		"aggregationRule": map[string]any{"clusterRoleSelectors": []any{}},
	})

	if got := relatedSkip(aggregated, opts).Reason; got == "" {
		t.Error("--skip-owned must drop an aggregated ClusterRole")
	}
}

func TestWriteRelated(t *testing.T) {
	t.Parallel()

	outDir := t.TempDir()
	opts := finalizedOpts(t, &options{outputDir: outDir, quiet: true, kindFilterCSV: "ConfigMap"})
	opts.related = newRelatedRefs()
	opts.unlisted = []unlistedType{{name: "runtimeclasses.node.k8s.io"}}

	cm := obj("v1", "ConfigMap", "shop", "c", nil)
	opts.related.observe(cm, true)

	rb := obj("rbac.authorization.k8s.io/v1", "RoleBinding", "shop", "rb", map[string]any{
		"roleRef": map[string]any{"kind": "ClusterRole", "name": "view"},
	})
	opts.related.observe(rb, true)

	pvc := obj("v1", "PersistentVolumeClaim", "shop", "data", map[string]any{
		"spec": map[string]any{"volumeName": "pv-1"},
	})
	opts.related.observe(pvc, true)

	// Written by the dump already: not written again, not counted again.
	existing := filepath.Join(outDir, "_cluster", "rbac.authorization.k8s.io_ClusterRole", "view.yaml")

	err := os.MkdirAll(filepath.Dir(existing), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(existing, []byte("kept\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	client := fakeRelatedClient(
		obj("v1", "Namespace", "", "shop", nil),
		obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "view", nil),
		// The StorageClass is named by the PV only.
		obj("v1", "PersistentVolume", "", "pv-1", map[string]any{"spec": map[string]any{"storageClassName": "fast"}}),
		obj("storage.k8s.io/v1", "StorageClass", "", "fast", nil),
	)

	err = writeRelated(client, opts)
	if err != nil {
		t.Fatal(err)
	}

	for _, rel := range []string{"_cluster/Namespace/shop.yaml", "_cluster/PersistentVolume/pv-1.yaml", "_cluster/storage.k8s.io_StorageClass/fast.yaml"} {
		_, err := os.Stat(filepath.Join(outDir, rel))
		if err != nil {
			t.Errorf("%s: %v", rel, err)
		}
	}

	if got := readFile(t, existing); got != "kept\n" {
		t.Errorf("existing file overwritten: %q", got)
	}

	want := map[string]int{"Namespace": 1, "PersistentVolume": 1, "StorageClass.storage.k8s.io": 1}
	if !maps.Equal(opts.resourceCounts, want) {
		t.Errorf("counts %v, want %v", opts.resourceCounts, want)
	}

	if len(opts.unlisted) != 1 {
		t.Errorf("unlisted changed: %v", opts.unlisted)
	}
}

func TestIncludeRelatedRefusesReadYAMLFrom(t *testing.T) {
	t.Parallel()

	cmd := buildRootCmd()
	cmd.SetArgs([]string{"--include-related", "--read-yaml-from", t.TempDir(), "-o", filepath.Join(t.TempDir(), "out")})
	cmd.SetOut(&strings.Builder{})
	cmd.SetErr(&strings.Builder{})

	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "--include-related") {
		t.Fatalf("want an --include-related error, got %v", err)
	}
}
