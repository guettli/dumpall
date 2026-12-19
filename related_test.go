package main

import (
	"maps"
	"slices"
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
