package main

import (
	"fmt"
	"slices"
	"strings"

	"github.com/guettli/kubenorm/normalize"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	gkNamespace = "/Namespace"
	valueTrue   = "true"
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
// in the dump (before --namespace-mapping). Cluster-scoped resources count
// as _cluster. A Namespace object is selected by its name only, unless
// --namespaces lists nothing but _cluster: -n shop,_cluster must not create
// every namespace of the dump.
func renderSelected(obj map[string]any, namespaces []string) bool {
	if len(namespaces) == 0 {
		return true
	}

	u := &unstructured.Unstructured{Object: obj}

	if groupKind(obj) == gkNamespace {
		named := slices.DeleteFunc(slices.Clone(namespaces), func(n string) bool { return n == normalize.ClusterNamespace })
		if len(named) > 0 {
			return matchesAnyGlob(named, u.GetName())
		}
	}

	opts := normalize.Options{Namespaces: namespaces}

	return opts.SkipReason(u, u.GetNamespace() != "").Reason == ""
}

// dumpNamespace is the namespace obj belongs to in the dump: its namespace,
// the name of a Namespace object, or _cluster.
func dumpNamespace(obj map[string]any) string {
	if ns := objNamespace(obj); ns != "" {
		return ns
	}

	if groupKind(obj) == gkNamespace {
		return objName(obj)
	}

	return normalize.ClusterNamespace
}

// unmatchedNamespaceWarnings warns about --namespaces entries and
// --namespace-mapping sources that match no namespace of the dump, e.g. a
// misspelled one: the render would silently lack it.
func unmatchedNamespaceWarnings(dumpNamespaces map[string]struct{}, r renderOpts) []string {
	var warnings []string

	for _, pattern := range r.namespaces {
		matched := false

		for ns := range dumpNamespaces {
			if matchesAnyGlob([]string{pattern}, ns) {
				matched = true

				break
			}
		}

		if !matched {
			warnings = append(warnings, fmt.Sprintf("--namespaces: %q matches no namespace of the dump", pattern))
		}
	}

	for oldNS := range r.mapping {
		if _, ok := dumpNamespaces[oldNS]; !ok {
			warnings = append(warnings, fmt.Sprintf("--namespace-mapping: the dump has no namespace %q", oldNS))
		}
	}

	slices.Sort(warnings)

	return warnings
}

// checkSealedSecretMapping refuses to move a SealedSecret into another
// namespace: strict and namespace-wide SealedSecrets (dumpall seals strict)
// are bound to their namespace, the controller would not unseal them.
func checkSealedSecretMapping(obj map[string]any, mapping map[string]string) error {
	if groupKind(obj) != "bitnami.com/SealedSecret" {
		return nil
	}

	newNS, ok := mapping[objNamespace(obj)]
	if !ok {
		return nil
	}

	if stringMap(objMetadata(obj), "annotations")["sealedsecrets.bitnami.com/cluster-wide"] == valueTrue {
		return nil
	}

	return fmt.Errorf("--namespace-mapping: the SealedSecret %s is sealed for the namespace %s, the controller would not unseal it in %s; "+
		"pass --sealed-secrets-key to write it as a Secret", objName(obj), objNamespace(obj), newNS)
}

// mapNamespaces moves obj into the namespaces of mapping: its own
// namespace, the name of a Namespace object, and the namespaces it refers
// to (ServiceAccount subjects of bindings, the claim of a
// PersistentVolume, the Services of webhooks and APIServices). Namespaces
// inside strings (DNS names like svc.ns.svc.cluster.local in env values or
// ConfigMaps) are not changed.
func mapNamespaces(obj map[string]any, mapping map[string]string) bool {
	if len(mapping) == 0 {
		return false
	}

	metadata := objMetadata(obj)
	changed := false

	mapField := func(m map[string]any) {
		if ns, ok := m["namespace"].(string); ok {
			if newNS, ok := mapping[ns]; ok {
				m["namespace"] = newNS
				changed = true
			}
		}
	}

	mapField(metadata)

	switch groupKind(obj) {
	case gkNamespace:
		name, _ := metadata["name"].(string)
		if newNS, ok := mapping[name]; ok {
			metadata["name"] = newNS
			changed = true

			// The api-server sets this label to the name.
			labels := stringMap(metadata, "labels")
			if _, ok := labels[namespaceNameLabel]; ok {
				labels[namespaceNameLabel] = newNS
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
	case "admissionregistration.k8s.io/ValidatingAdmissionPolicyBinding", "admissionregistration.k8s.io/MutatingAdmissionPolicyBinding":
		mapField(stringMap(stringMap(obj, fieldSpec), "paramRef"))
	}

	// namespaceSelectors that select by name (NetworkPolicies, webhooks,
	// admission policy bindings, ...).
	if mapNamespaceSelectors(obj, mapping) {
		changed = true
	}

	return changed
}

// namespaceNameLabel is set by the api-server to the name of a Namespace.
const namespaceNameLabel = "kubernetes.io/metadata.name"

// mapNamespaceSelectors maps namespaceNameLabel in every namespaceSelector
// of v (matchLabels and matchExpressions).
func mapNamespaceSelectors(v any, mapping map[string]string) bool {
	changed := false

	switch t := v.(type) {
	case map[string]any:
		for key, child := range t {
			if sel, ok := child.(map[string]any); ok && key == "namespaceSelector" {
				if mapSelector(sel, mapping) {
					changed = true
				}
			}

			if mapNamespaceSelectors(child, mapping) {
				changed = true
			}
		}
	case []any:
		for _, child := range t {
			if mapNamespaceSelectors(child, mapping) {
				changed = true
			}
		}
	}

	return changed
}

func mapSelector(sel map[string]any, mapping map[string]string) bool {
	changed := false

	matchLabels := stringMap(sel, "matchLabels")
	if ns, ok := matchLabels[namespaceNameLabel].(string); ok {
		if newNS, ok := mapping[ns]; ok {
			matchLabels[namespaceNameLabel] = newNS
			changed = true
		}
	}

	exprs, _ := sel["matchExpressions"].([]any)
	for _, e := range exprs {
		expr, ok := e.(map[string]any)
		if !ok || expr["key"] != namespaceNameLabel {
			continue
		}

		values, _ := expr["values"].([]any)
		for i, v := range values {
			if ns, ok := v.(string); ok {
				if newNS, ok := mapping[ns]; ok {
					values[i] = newNS
					changed = true
				}
			}
		}
	}

	return changed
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
