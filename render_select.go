package main

import (
	"fmt"
	"strings"

	"github.com/guettli/kubenorm/normalize"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"
)

// parseNamespaceMapping parses --namespace-mapping: old:new pairs, like
// velero restore --namespace-mappings.
func parseNamespaceMapping(pairs []string) (map[string]string, error) {
	mapping := map[string]string{}
	targets := map[string]string{}

	for _, pair := range pairs {
		oldNS, newNS, ok := strings.Cut(strings.TrimSpace(pair), ":")
		if !ok || oldNS == "" || newNS == "" {
			return nil, fmt.Errorf("--namespace-mapping %q: want OLD:NEW", pair)
		}

		if errs := validation.IsDNS1123Label(newNS); len(errs) > 0 {
			return nil, fmt.Errorf("--namespace-mapping %q: %s is no valid namespace name: %s", pair, newNS, strings.Join(errs, ", "))
		}

		if prev, dup := mapping[oldNS]; dup && prev != newNS {
			return nil, fmt.Errorf("--namespace-mapping: %s is mapped to %s and %s", oldNS, prev, newNS)
		}

		if prev, dup := targets[newNS]; dup && prev != oldNS {
			return nil, fmt.Errorf("--namespace-mapping: %s and %s are both mapped to %s", prev, oldNS, newNS)
		}

		mapping[oldNS] = newNS
		targets[newNS] = oldNS
	}

	return mapping, nil
}

// renderSelected tells whether --namespaces selects obj, by its namespace
// in the dump (before --namespace-mapping). Namespace objects count as
// their namespace, cluster-scoped resources as _cluster.
func renderSelected(obj map[string]any, namespaces []string) bool {
	if len(namespaces) == 0 {
		return true
	}

	u := &unstructured.Unstructured{Object: obj}
	opts := normalize.Options{Namespaces: namespaces}

	return opts.SkipReason(u, u.GetNamespace() != "").Reason == ""
}

// mapNamespaces moves obj into the namespaces of mapping: its own
// namespace, the name of a Namespace object, and the namespaces it refers
// to (ServiceAccount subjects of bindings, the claim of a
// PersistentVolume, the Services of webhooks and APIServices). Namespaces
// inside strings (DNS names like svc.ns.svc.cluster.local in env values or
// ConfigMaps) are not changed.
func mapNamespaces(obj map[string]any, mapping map[string]string) {
	if len(mapping) == 0 {
		return
	}

	metadata := objMetadata(obj)

	mapField := func(m map[string]any) {
		if ns, ok := m["namespace"].(string); ok {
			if newNS, ok := mapping[ns]; ok {
				m["namespace"] = newNS
			}
		}
	}

	mapField(metadata)

	switch groupKind(obj) {
	case "/Namespace":
		name, _ := metadata["name"].(string)
		if newNS, ok := mapping[name]; ok {
			metadata["name"] = newNS

			// The api-server sets this label to the name.
			labels := stringMap(metadata, "labels")
			if _, ok := labels["kubernetes.io/metadata.name"]; ok {
				labels["kubernetes.io/metadata.name"] = newNS
			}
		}
	case groupRBAC + "/RoleBinding", groupRBAC + "/ClusterRoleBinding":
		subjects, _ := obj["subjects"].([]any)
		for _, s := range subjects {
			if m, ok := s.(map[string]any); ok {
				mapField(m)
			}
		}
	case gkPersistentVolume:
		mapField(stringMap(stringMap(obj, fieldSpec), "claimRef"))
	case "admissionregistration.k8s.io/MutatingWebhookConfiguration", "admissionregistration.k8s.io/ValidatingWebhookConfiguration":
		webhooks, _ := obj["webhooks"].([]any)
		for _, w := range webhooks {
			if m, ok := w.(map[string]any); ok {
				mapField(stringMap(stringMap(m, "clientConfig"), "service"))
			}
		}
	case gkAPIService:
		mapField(stringMap(stringMap(obj, fieldSpec), "service"))
	case "apiextensions.k8s.io/CustomResourceDefinition":
		// The conversion webhook of the CRD.
		mapField(stringMap(stringMap(stringMap(stringMap(stringMap(obj, fieldSpec), "conversion"), "webhook"), "clientConfig"), "service"))
	}
}

// checkUniqueAfterMapping fails if two resources are the same resource
// after --namespace-mapping, e.g. a:b while the dump has b too: one would
// overwrite the other when applied.
func checkUniqueAfterMapping(objects []renderObject) error {
	seen := map[string]string{}

	for _, o := range objects {
		id := groupKind(o.obj) + " " + objNamespace(o.obj) + "/" + objName(o.obj)
		if prev, dup := seen[id]; dup {
			return fmt.Errorf("--namespace-mapping: %s and %s are both %s", prev, o.key, id)
		}

		seen[id] = o.key
	}

	return nil
}
