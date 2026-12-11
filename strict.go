package main

import (
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"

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
	err  error
}

func resourceTypeName(gr schema.GroupResource) string {
	return gr.String()
}

// discoveryFailures turns the error of a partial discovery into unlisted
// types. ServerPreferredResources returns the resources of the other groups
// together with ErrGroupDiscoveryFailed. Other errors are returned.
func discoveryFailures(err error) ([]unlistedType, error) {
	if err == nil {
		return nil, nil
	}

	var groupErr *discovery.ErrGroupDiscoveryFailed
	if !errors.As(err, &groupErr) {
		return nil, err
	}

	unlisted := make([]unlistedType, 0, len(groupErr.Groups))

	for gv, gvErr := range groupErr.Groups {
		group := gv.Group
		if group == "" {
			group = "core"
		}

		unlisted = append(unlisted, unlistedType{
			name: "*." + group,
			err:  fmt.Errorf("discovery of %s failed: %w", gv.String(), gvErr),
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
	notAllowed := 0

	for _, u := range unlisted {
		if !matchesAnyGlob(allowed, u.name) {
			notAllowed++

			lines = append(lines, fmt.Sprintf("  %s: %v", u.name, u.err))

			continue
		}

		if !quiet {
			lines = append(lines, fmt.Sprintf("  %s (allowed by --allow-unlisted): %v", u.name, u.err))
		}
	}

	if len(lines) > 0 {
		fmt.Fprintf(out, "Warning: %s could not be listed, the dump lacks their resources:\n%s\n",
			countTypes(len(unlisted)), strings.Join(lines, "\n"))
	}

	if !strict || notAllowed == 0 {
		return nil
	}

	return fmt.Errorf("--strict: %s could not be listed (see above). "+
		"Fix the cause (e.g. RBAC), or accept the gap with --allow-unlisted %s",
		countTypes(notAllowed), notAllowedNames(unlisted, allowed))
}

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

	return strings.Join(names, ",")
}
