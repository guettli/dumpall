package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/guettli/kubenorm/normalize"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// The cluster-scoped types --include-related adds. They are stable APIs, so
// the versions are fixed.
var (
	crdsGVR                = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	clusterRolesGVR        = schema.GroupVersionResource{Group: groupRBAC, Version: "v1", Resource: "clusterroles"}
	clusterRoleBindingsGVR = schema.GroupVersionResource{Group: groupRBAC, Version: "v1", Resource: "clusterrolebindings"}
	storageClassesGVR      = schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}
	persistentVolumesGVR   = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}
	ingressClassesGVR      = schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingressclasses"}
	priorityClassesGVR     = schema.GroupVersionResource{Group: "scheduling.k8s.io", Version: "v1", Resource: "priorityclasses"}
	runtimeClassesGVR      = schema.GroupVersionResource{Group: "node.k8s.io", Version: "v1", Resource: "runtimeclasses"}
	mutatingWebhooksGVR    = schema.GroupVersionResource{Group: "admissionregistration.k8s.io", Version: "v1", Resource: "mutatingwebhookconfigurations"}
	validatingWebhooksGVR  = schema.GroupVersionResource{Group: "admissionregistration.k8s.io", Version: "v1", Resource: "validatingwebhookconfigurations"}
	apiServicesGVR         = schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}
	// PersistentVolumes before StorageClasses: a PV names its StorageClass.
	relatedByNameGVRsInOrder = []schema.GroupVersionResource{
		namespacesGVR, clusterRolesGVR, persistentVolumesGVR, storageClassesGVR, ingressClassesGVR, priorityClassesGVR, runtimeClassesGVR,
	}
	relatedKinds = map[schema.GroupVersionResource]string{
		namespacesGVR: "Namespace", clusterRolesGVR: kindClusterRole, persistentVolumesGVR: "PersistentVolume",
		storageClassesGVR: "StorageClass", ingressClassesGVR: "IngressClass", priorityClassesGVR: "PriorityClass",
		runtimeClassesGVR: "RuntimeClass", mutatingWebhooksGVR: "MutatingWebhookConfiguration",
		validatingWebhooksGVR: "ValidatingWebhookConfiguration",
	}
)

// relatedRefs collects, while the dump is written, what the written
// resources need from outside the selection: their CRDs, and cluster-scoped
// resources they name. Safe for concurrent use by the write workers.
type relatedRefs struct {
	mu sync.Mutex
	// groupKinds: the kinds written, for their CRDs.
	groupKinds map[schema.GroupKind]struct{}
	// namespaces: the namespaces of the written resources, for the
	// ClusterRoleBindings of their ServiceAccounts and the webhooks and
	// APIServices backed by their Services.
	namespaces map[string]struct{}
	// byName: cluster-scoped resources named by a written resource.
	byName map[schema.GroupVersionResource]map[string]struct{}
}

func newRelatedRefs() *relatedRefs {
	return &relatedRefs{
		groupKinds: map[schema.GroupKind]struct{}{},
		namespaces: map[string]struct{}{},
		byName:     map[schema.GroupVersionResource]map[string]struct{}{},
	}
}

func (r *relatedRefs) addName(gvr schema.GroupVersionResource, name string) {
	if name == "" {
		return
	}

	if r.byName[gvr] == nil {
		r.byName[gvr] = map[string]struct{}{}
	}

	r.byName[gvr][name] = struct{}{}
}

// observe records what item refers to. It must see item before
// normalization.
func (r *relatedRefs) observe(item *unstructured.Unstructured, isNamespaced bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	gk := item.GroupVersionKind().GroupKind()
	r.groupKinds[gk] = struct{}{}

	if isNamespaced && item.GetNamespace() != "" {
		r.namespaces[item.GetNamespace()] = struct{}{}
		// The Namespace object: --kind and --selector may not select it.
		r.addName(namespacesGVR, item.GetNamespace())
	}

	obj := item.Object

	switch gk {
	case schema.GroupKind{Group: groupRBAC, Kind: "RoleBinding"}:
		if kind, _, _ := unstructured.NestedString(obj, "roleRef", "kind"); kind == kindClusterRole {
			name, _, _ := unstructured.NestedString(obj, "roleRef", "name")
			r.addName(clusterRolesGVR, name)
		}
	case schema.GroupKind{Kind: "PersistentVolumeClaim"}:
		name, _, _ := unstructured.NestedString(obj, fieldSpec, "storageClassName")
		r.addName(storageClassesGVR, name)
		name, _, _ = unstructured.NestedString(obj, fieldSpec, "volumeName")
		r.addName(persistentVolumesGVR, name)
	case schema.GroupKind{Group: "networking.k8s.io", Kind: "Ingress"}:
		name, _, _ := unstructured.NestedString(obj, fieldSpec, "ingressClassName")
		r.addName(ingressClassesGVR, name)
	case schema.GroupKind{Group: "apps", Kind: "StatefulSet"}:
		templates, _, _ := unstructured.NestedSlice(obj, fieldSpec, "volumeClaimTemplates")
		for _, t := range templates {
			if m, ok := t.(map[string]any); ok {
				name, _, _ := unstructured.NestedString(m, fieldSpec, "storageClassName")
				r.addName(storageClassesGVR, name)
			}
		}
	}

	// Pods, and every kind with a Pod template (workloads, Jobs, CronJobs,
	// custom resources like Argo Rollouts).
	podSpecPaths := [][]string{{fieldSpec, "template", fieldSpec}, {fieldSpec, "jobTemplate", fieldSpec, "template", fieldSpec}}
	if gk == (schema.GroupKind{Kind: "Pod"}) {
		podSpecPaths = [][]string{{fieldSpec}}
	}

	for _, path := range podSpecPaths {
		spec, found, _ := unstructured.NestedMap(obj, path...)
		if !found {
			continue
		}

		name, _, _ := unstructured.NestedString(spec, "priorityClassName")
		r.addName(priorityClassesGVR, name)
		name, _, _ = unstructured.NestedString(spec, "runtimeClassName")
		r.addName(runtimeClassesGVR, name)
	}
}

// relatedObjects fetches the cluster-scoped resources the written resources
// need. Types it cannot read are returned as unlisted (see --strict).
func (r *relatedRefs) relatedObjects(client dynamic.Interface) ([]*unstructured.Unstructured, []unlistedType, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var (
		objs     []*unstructured.Unstructured
		unlisted []unlistedType
	)

	list := func(gvr schema.GroupVersionResource, kind string, keep func(map[string]any) bool) error {
		l, err := client.Resource(gvr).List(context.TODO(), meta.ListOptions{})

		switch {
		case apierrors.IsNotFound(err):
			// The api-server does not serve the type.
			return nil
		case err != nil:
			if isUnlistableError(err) {
				unlisted = append(unlisted, unlistedType{name: resourceTypeName(gvr.GroupResource()), group: gvr.Group, kind: kind, err: err})

				return nil
			}

			return fmt.Errorf("--include-related: listing %s: %w", gvr.Resource, err)
		}

		for i := range l.Items {
			if keep(l.Items[i].Object) {
				objs = append(objs, &l.Items[i])
			}
		}

		return nil
	}

	err := list(crdsGVR, "CustomResourceDefinition", func(obj map[string]any) bool {
		group, _, _ := unstructured.NestedString(obj, fieldSpec, "group")
		kind, _, _ := unstructured.NestedString(obj, fieldSpec, "names", "kind")
		_, ok := r.groupKinds[schema.GroupKind{Group: group, Kind: kind}]

		return ok
	})
	if err != nil {
		return nil, nil, err
	}

	err = list(clusterRoleBindingsGVR, "ClusterRoleBinding", func(obj map[string]any) bool {
		subjects, _, _ := unstructured.NestedSlice(obj, "subjects")
		for _, s := range subjects {
			m, ok := s.(map[string]any)
			if !ok {
				continue
			}

			var ns string

			switch m["kind"] {
			case "ServiceAccount":
				ns, _ = m["namespace"].(string)
			case "Group":
				// All ServiceAccounts of a namespace.
				name, _ := m["name"].(string)
				ns, _ = strings.CutPrefix(name, "system:serviceaccounts:")
			default:
				continue
			}

			if _, ok := r.namespaces[ns]; ok && ns != "" {
				if kind, _, _ := unstructured.NestedString(obj, "roleRef", "kind"); kind == kindClusterRole {
					name, _, _ := unstructured.NestedString(obj, "roleRef", "name")
					r.addName(clusterRolesGVR, name)
				}

				return true
			}
		}

		return false
	})
	if err != nil {
		return nil, nil, err
	}

	for _, gvr := range []schema.GroupVersionResource{mutatingWebhooksGVR, validatingWebhooksGVR} {
		err = list(gvr, relatedKinds[gvr], func(obj map[string]any) bool {
			webhooks, _, _ := unstructured.NestedSlice(obj, "webhooks")
			for _, w := range webhooks {
				m, ok := w.(map[string]any)
				if !ok {
					continue
				}

				ns, _, _ := unstructured.NestedString(m, "clientConfig", "service", "namespace")
				if _, ok := r.namespaces[ns]; ok {
					return true
				}
			}

			return false
		})
		if err != nil {
			return nil, nil, err
		}
	}

	err = list(apiServicesGVR, "APIService", func(obj map[string]any) bool {
		ns, _, _ := unstructured.NestedString(obj, fieldSpec, "service", "namespace")
		_, ok := r.namespaces[ns]

		return ok
	})
	if err != nil {
		return nil, nil, err
	}

	for _, gvr := range relatedByNameGVRsInOrder {
		got, u, err := r.getByName(client, gvr)
		if err != nil {
			return nil, nil, err
		}

		objs = append(objs, got...)
		unlisted = append(unlisted, u...)

		if gvr == persistentVolumesGVR {
			for _, pv := range got {
				name, _, _ := unstructured.NestedString(pv.Object, fieldSpec, "storageClassName")
				r.addName(storageClassesGVR, name)
			}
		}
	}

	return objs, unlisted, nil
}

// getByName gets the resources of gvr that written resources name. A
// dangling reference (a deleted StorageClass) is no error. Call with r.mu
// held.
func (r *relatedRefs) getByName(client dynamic.Interface, gvr schema.GroupVersionResource) ([]*unstructured.Unstructured, []unlistedType, error) {
	names := make([]string, 0, len(r.byName[gvr]))
	for name := range r.byName[gvr] {
		names = append(names, name)
	}

	sort.Strings(names)

	objs := make([]*unstructured.Unstructured, 0, len(names))

	for _, name := range names {
		obj, err := client.Resource(gvr).Get(context.TODO(), name, meta.GetOptions{})

		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil && isUnlistableError(err):
			// One entry per type is enough.
			return objs, []unlistedType{{name: resourceTypeName(gvr.GroupResource()), group: gvr.Group, kind: relatedKinds[gvr], err: err}}, nil
		case err != nil:
			return nil, nil, fmt.Errorf("--include-related: getting %s %s: %w", gvr.Resource, name, err)
		}

		objs = append(objs, obj)
	}

	return objs, nil, nil
}

// isUnlistableError tells whether err means dumpall may not read a type
// (RBAC), rather than a broken connection.
func isUnlistableError(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsMethodNotSupported(err)
}

// relatedSkip tells why a related resource is not written. The selection
// filters (--namespaces, --kind, --name-regex, --selector,
// --read-resource-names-from) do not apply, they are what related
// resources are added to; the exclude label, the ignore config and
// --skip-owned do.
func relatedSkip(item *unstructured.Unstructured, opts *options) normalize.Skip {
	if hasExcludeLabel(item.GetLabels()) {
		return normalize.Skip{Reason: skipReasonExcludeLabel}
	}

	n := *opts.normOptions()
	n.Namespaces = nil
	n.Kinds = nil
	n.NameRegex = nil

	return n.SkipReason(item, false)
}

// writeRelated writes the related resources that the dump does not contain
// already.
func writeRelated(client dynamic.Interface, opts *options) error {
	objs, unlisted, err := opts.related.relatedObjects(client)
	if err != nil {
		return err
	}

	// The dump may have failed to list the type already.
	for _, u := range unlisted {
		if !slices.ContainsFunc(opts.unlisted, func(o unlistedType) bool { return o.name == u.name }) {
			opts.unlisted = append(opts.unlisted, u)
		}
	}

	var written []string

	for _, obj := range objs {
		if relatedSkip(obj, opts).Reason != "" {
			continue
		}

		filePath := filepath.Join(opts.outputDir, normalize.RelPath(obj, false))

		_, err := os.Lstat(filePath)
		if err == nil {
			// In the selection already, or related to two resources.
			continue
		}

		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("--include-related: %w", err)
		}

		kind := kindKey(obj)

		filePath, err = processUnstructured(obj, false, opts)
		if err != nil {
			return fmt.Errorf("--include-related: %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}

		if opts.resourceCounts == nil {
			opts.resourceCounts = map[string]int{}
		}

		opts.resourceCounts[kind]++

		written = append(written, filePath)
	}

	if !opts.quiet {
		slices.Sort(written)

		for _, p := range written {
			fmt.Printf("Written (related): %s\n", p)
		}

		fmt.Printf("Related files written: %d\n", len(written))
	}

	return nil
}
