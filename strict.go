package main

import (
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"sort"
	"strings"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
)

// unlistedType is a resource type dumpall could not list (missing RBAC, a
// broken aggregated API or conversion webhook, ...), so the dump lacks all
// its resources.
type unlistedType struct {
	// name is RESOURCE.GROUP like in RBAC and kubectl (endpoints,
	// objectstores.barmancloud.cnpg.io). If the discovery of a whole API
	// group failed, the resources are unknown and name is *.GROUP.
	name string
	// group and kind tell which resources are missing; kind is empty if
	// the discovery of the group failed (all its kinds are missing).
	group string
	kind  string
	err   error
}

// covers tells whether item is of a type that could not be listed.
func (u unlistedType) covers(item *unstructured.Unstructured) bool {
	gk := item.GroupVersionKind().GroupKind()

	return gk.Group == u.group && (u.kind == "" || gk.Kind == u.kind)
}

func unlistedCovers(unlisted []unlistedType, item *unstructured.Unstructured) bool {
	return slices.ContainsFunc(unlisted, func(u unlistedType) bool { return u.covers(item) })
}

func resourceTypeName(gr schema.GroupResource) string {
	return gr.String()
}

// discoveryFailures turns the error of a partial discovery into unlisted
// types. ServerPreferredResources returns the resources of the other groups
// together with ErrGroupDiscoveryFailed. Other errors are returned.
//
// The error lists failed GroupVersions. If another version of the group
// works, ServerPreferredResources returns its resources, so nothing is
// missing. Several failed versions of a group are reported once.
func discoveryFailures(err error, resourceList []*meta.APIResourceList) ([]unlistedType, error) {
	if err == nil {
		return nil, nil
	}

	var groupErr *discovery.ErrGroupDiscoveryFailed
	if !errors.As(err, &groupErr) {
		return nil, err
	}

	discovered := make(map[string]bool)

	for _, list := range resourceList {
		gv, parseErr := schema.ParseGroupVersion(list.GroupVersion)
		if parseErr == nil && len(list.APIResources) > 0 {
			discovered[gv.Group] = true
		}
	}

	failed := make(map[string][]string)

	for gv, gvErr := range groupErr.Groups {
		if !discovered[gv.Group] {
			failed[gv.Group] = append(failed[gv.Group], fmt.Sprintf("%s: %v", gv.String(), gvErr))
		}
	}

	unlisted := make([]unlistedType, 0, len(failed))

	for group, msgs := range failed {
		sort.Strings(msgs)

		unlisted = append(unlisted, unlistedType{
			name:  "*." + group,
			group: group,
			err:   fmt.Errorf("discovery failed: %s", strings.Join(msgs, "; ")),
		})
	}

	return unlisted, nil
}

// validateAllowUnlisted checks the globs of --allow-unlisted.
func validateAllowUnlisted(patterns []string) error {
	for _, pattern := range patterns {
		_, err := path.Match(pattern, "")
		if err != nil {
			return fmt.Errorf("--allow-unlisted: invalid glob %q: %w", pattern, err)
		}
	}

	return nil
}

// reportUnlisted prints the resource types that are missing in the dump.
// With strict it returns an error if one of them is not allowed by
// --allow-unlisted. It prints even with quiet, a dump that lacks resources
// must not look complete; only the allowed types are left out then.
func reportUnlisted(out io.Writer, unlisted []unlistedType, allowed []string, strict, quiet bool) error {
	sort.Slice(unlisted, func(i, j int) bool { return unlisted[i].name < unlisted[j].name })

	lines := make([]string, 0, len(unlisted))

	for _, u := range unlisted {
		if !matchesAnyGlob(allowed, u.name) {
			lines = append(lines, fmt.Sprintf("  %s: %v", u.name, u.err))

			continue
		}

		if !quiet {
			lines = append(lines, fmt.Sprintf("  %s (allowed by --allow-unlisted): %v", u.name, u.err))
		}
	}

	if len(lines) > 0 {
		fmt.Fprintf(out, "Warning: %s could not be listed, the dump lacks their resources:\n%s\n",
			countTypes(len(lines)), strings.Join(lines, "\n"))
	}

	return strictError(unlisted, allowed, strict)
}

// strictError is the error of --strict: some unlisted types are not allowed.
func strictError(unlisted []unlistedType, allowed []string, strict bool) error {
	if !strict {
		return nil
	}

	notAllowed := 0

	for _, u := range unlisted {
		if !matchesAnyGlob(allowed, u.name) {
			notAllowed++
		}
	}

	if notAllowed == 0 {
		return nil
	}

	return fmt.Errorf("--strict: %s could not be listed (see above). "+
		"Fix the cause (e.g. RBAC), or accept the gap with --allow-unlisted '%s'",
		countTypes(notAllowed), notAllowedNames(unlisted, allowed))
}

// maxSuggestedNames limits the --allow-unlisted suggestion of the error.
const maxSuggestedNames = 5

func countTypes(n int) string {
	if n == 1 {
		return "1 resource type"
	}

	return fmt.Sprintf("%d resource types", n)
}

func notAllowedNames(unlisted []unlistedType, allowed []string) string {
	names := make([]string, 0, len(unlisted))

	for _, u := range unlisted {
		if !matchesAnyGlob(allowed, u.name) {
			names = append(names, u.name)
		}
	}

	if len(names) > maxSuggestedNames {
		names = append(names[:maxSuggestedNames], "...")
	}

	return strings.Join(names, ",")
}

func unlistedNames(unlisted []unlistedType) []string {
	names := make([]string, 0, len(unlisted))
	for _, u := range unlisted {
		names = append(names, u.name)
	}

	sort.Strings(names)

	return names
}
