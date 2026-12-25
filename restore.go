package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/guettli/kubenorm/normalize"
	"github.com/spf13/cobra"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/restmapper"
)

// restoreFieldManager owns the fields dumpall restore writes.
const restoreFieldManager = "dumpall-restore"

const (
	existingSkip   = "skip"
	existingFail   = "fail"
	existingUpdate = "update"
)

type restoreOpts struct {
	render     renderOpts
	kubeconfig *kubeconfigOptions
	existing   string
	dryRun     bool
	strict     bool
	updateCRDs bool
	crdTimeout time.Duration
	out        io.Writer
}

func buildRestoreCmd(kubeconfig *kubeconfigOptions) *cobra.Command {
	r := restoreOpts{kubeconfig: kubeconfig}

	cmd := &cobra.Command{
		Use:   "restore <dump-dir>",
		Short: "Restore a dump into the cluster: create what is missing, report what exists",
		Long: "Restore the resources of a dump (best made with --backup) into the cluster of the current\n" +
			"context. It selects, decrypts, cleans and orders the resources like 'dumpall render'.\n\n" +
			"Resources that already exist are not changed (--existing=skip): identical ones are reported\n" +
			"as unchanged, others as differing. ServiceAccounts are merged (server-side apply, no force),\n" +
			"like Velero does. --existing=update updates namespaced resources with server-side apply\n" +
			"(field manager " + restoreFieldManager + ", conflicts are reported, not forced); cluster-scoped\n" +
			"resources are kept (CRDs are updated with --update-crds). --existing=fail stops before\n" +
			"writing anything if a resource exists with other content.\n\n" +
			"Left out like with render, plus what a controller of the new cluster creates again:\n" +
			"what k3s deploys (--include-distro-managed), what Flux or Argo CD manage (--include-gitops),\n" +
			"and what a controller creates from an owner of the dump.\n\n" +
			"CRDs are created first; the restore waits until they are established.\n" +
			"--dry-run prints the plan and checks the creates with a server-side dry-run.",
		SilenceUsage: true,
		Args:         cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return runRestore(r, args[0])
		},
	}

	cmd.Flags().StringVar(&r.existing, "existing", existingSkip, "What to do with resources that already exist: skip (report them), update (server-side apply of namespaced resources, no force), fail (stop before writing if one differs)")
	cmd.Flags().BoolVar(&r.dryRun, "dry-run", false, "Print the plan, check creates and updates with a server-side dry-run, change nothing")
	cmd.Flags().BoolVar(&r.strict, "strict", false, "Fail if resources were skipped because they differ")
	cmd.Flags().BoolVar(&r.updateCRDs, "update-crds", false, "With --existing=update: also update CRDs that differ (an older CRD may drop served versions)")
	cmd.Flags().DurationVar(&r.crdTimeout, "crd-timeout", 2*time.Minute, "How long to wait for created CRDs to be established")
	cmd.Flags().StringSliceVar(&r.render.sealedKeys, "sealed-secrets-key", nil, "Private key(s) of the Sealed Secrets controller (PEM, or the key Secrets as YAML): restore SealedSecrets of the dump as Secrets")
	cmd.Flags().StringVarP(&r.render.namespacesCSV, "namespaces", "n", "", "Restore only the resources of these namespaces of the dump (comma-separated, globs); _cluster selects the cluster-scoped resources")
	cmd.Flags().StringSliceVar(&r.render.namespaceMapping, "namespace-mapping", nil, "Restore namespaces under another name, OLD:NEW (see render --namespace-mapping)")
	cmd.Flags().BoolVarP(&r.render.verbose, "verbose", "v", false, "List every resource with its action, and the resources that were left out")
	addOwnershipFlags(cmd, &r.render)

	return cmd
}

// restoreAction is what the restore does with a resource.
type restoreAction string

const (
	actionCreate    restoreAction = "create"
	actionUnchanged restoreAction = "unchanged"
	actionDiffers   restoreAction = "skipped, differs"
	actionUpdate    restoreAction = "update"
	actionKept      restoreAction = "kept, cluster-scoped"
	actionError     restoreAction = "error"
)

// restoreItem is a resource of the dump with its plan.
type restoreItem struct {
	renderObject

	action restoreAction
	// detail: the differing fields, or the error.
	detail string
	// pending: the type or namespace is created by this restore, the item
	// can not be checked before.
	pending string
	// merge: the object to apply instead of obj (the imagePullSecrets of a
	// ServiceAccount that exists).
	merge map[string]any
}

func (i *restoreItem) id() string {
	if ns := objNamespace(i.obj); ns != "" {
		return fmt.Sprintf("%s %s/%s", groupKind(i.obj), ns, objName(i.obj))
	}

	return fmt.Sprintf("%s %s", groupKind(i.obj), objName(i.obj))
}

// restorer holds the clients of a restore.
type restorer struct {
	opts   restoreOpts
	client dynamic.Interface
	mapper *restmapper.DeferredDiscoveryRESTMapper
	out    io.Writer
	// norm normalizes the live resources like the dump: with the CRDs of
	// the cluster (canonical quantities, no defaults).
	norm *normalize.Options
}

func runRestore(r restoreOpts, dir string) error {
	switch r.existing {
	case existingSkip, existingFail, existingUpdate:
	default:
		return fmt.Errorf("--existing %q: want skip, update or fail", r.existing)
	}

	if r.updateCRDs && r.existing != existingUpdate {
		return errors.New("--update-crds needs --existing=update")
	}

	var err error

	r.render.namespaces, err = normalize.ParseNamespacesCSV(r.render.namespacesCSV)
	if err != nil {
		return fmt.Errorf("parsing --namespaces: %w", err)
	}

	r.render.mapping, err = parseNamespaceMapping(r.render.namespaceMapping)
	if err != nil {
		return err
	}

	out := r.out
	if out == nil {
		out = os.Stderr
	}

	dm, err := readDumpMeta(dir)
	if err != nil {
		return fmt.Errorf("%s is no dump of dumpall: %w", dir, err)
	}

	if !dm.Backup {
		fmt.Fprintf(out, "Warning: %s was not made with --backup: it may lack Secrets, resources or fields.\n", dir)
	}

	if len(dm.Unlisted) > 0 {
		fmt.Fprintf(out, "Warning: the dump lacks resource types that could not be listed: %s\n", strings.Join(dm.Unlisted, ", "))
	}

	objects, leftOut, warnings, err := readRenderObjects(dir, r.render)
	if err != nil {
		return err
	}

	config, err := restConfig(r.kubeconfig, true)
	if err != nil {
		return err
	}

	// Like the dump: no client-side throttling, the reads are bounded by
	// restoreReaders.
	config.QPS = -1
	config.Burst = -1

	client, err := dynamic.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create dynamic client: %w", err)
	}

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create discovery client: %w", err)
	}

	rs := &restorer{
		opts:   r,
		client: client,
		mapper: restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discoveryClient)),
		out:    out,
	}

	rs.norm, err = restoreNormOptions(client, out)
	if err != nil {
		return err
	}

	items := make([]*restoreItem, len(objects))
	for i, o := range objects {
		items[i] = &restoreItem{renderObject: o}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err = rs.plan(ctx, items)
	if err != nil {
		return err
	}

	if r.existing == existingFail {
		err = failOnDiffers(items)
		if err != nil {
			rs.report("Plan", items, leftOut, warnings)
			return err
		}
	}

	verb := "Restore"

	if r.dryRun {
		verb = "Dry-run"

		rs.dryRunItems(ctx, items)
	} else {
		rs.execute(ctx, items)
	}

	rs.report(verb, items, leftOut, warnings)

	return restoreResult(items, r)
}

// plan decides the action of each item: create if it does not exist,
// otherwise compare it with the live resource.
func (rs *restorer) plan(ctx context.Context, items []*restoreItem) error {
	mappings := make([]*apimeta.RESTMapping, len(items))

	for i, item := range items {
		gvk := item.gvk()

		mapping, err := rs.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		if err != nil && !apimeta.IsNoMatchError(err) {
			return fmt.Errorf("%s: %w", item.key, err)
		}

		mappings[i] = mapping
	}

	lives := rs.fetchLive(ctx, items, mappings)
	createdCRDs := map[schema.GroupKind]bool{}
	createdNamespaces := map[string]bool{}

	for i, item := range items {
		mapping := mappings[i]
		if mapping == nil {
			gvk := item.gvk()
			if createdCRDs[gvk.GroupKind()] {
				item.action = actionCreate
				item.pending = "its CRD is created by this restore"

				continue
			}

			item.action = actionError
			item.detail = fmt.Sprintf("the cluster does not serve %s (missing CRD?)", gvk.GroupVersion().String())

			continue
		}

		if ns := objNamespace(item.obj); ns != "" && createdNamespaces[ns] {
			item.action = actionCreate
			item.pending = "its namespace is created by this restore"

			continue
		}

		live := lives[i]

		switch {
		case apierrors.IsNotFound(live.err):
			item.action = actionCreate

			switch groupKind(item.obj) {
			case gkCRD:
				createdCRDs[crdGroupKind(item.obj)] = true
			case gkNamespace:
				createdNamespaces[objName(item.obj)] = true
			}
		case live.err != nil:
			item.action = actionError
			item.detail = "reading the live resource: " + live.err.Error()
		default:
			rs.planExisting(item, live.obj, mapping.Scope.Name() == apimeta.RESTScopeNameRoot)
		}
	}

	return nil
}

// liveResult is a resource read from the cluster.
type liveResult struct {
	obj map[string]any
	err error
}

// restoreReaders is the number of concurrent reads of the plan.
const restoreReaders = 16

// fetchLive reads the live version of each item that has a mapping,
// concurrently: a restore checks every resource of the dump.
func (rs *restorer) fetchLive(ctx context.Context, items []*restoreItem, mappings []*apimeta.RESTMapping) []liveResult {
	results := make([]liveResult, len(items))
	jobs := make(chan int)

	var wg sync.WaitGroup

	for range restoreReaders {
		wg.Go(func() {
			for i := range jobs {
				u, err := rs.resource(mappings[i], objNamespace(items[i].obj)).Get(ctx, objName(items[i].obj), meta.GetOptions{})
				if err != nil {
					results[i].err = err
					continue
				}

				results[i].obj = u.Object
			}
		})
	}

	for i := range items {
		if mappings[i] != nil {
			jobs <- i
		}
	}

	close(jobs)
	wg.Wait()

	return results
}

// planExisting decides what happens with a resource that exists.
func (rs *restorer) planExisting(item *restoreItem, live map[string]any, clusterScoped bool) {
	paths, err := differingFields(rs.norm, item.obj, live)
	if err != nil {
		item.action = actionError
		item.detail = err.Error()

		return
	}

	if len(paths) == 0 {
		item.action = actionUnchanged

		return
	}

	item.detail = strings.Join(paths, ", ")

	if groupKind(item.obj) == gkServiceAccount && rs.opts.existing != existingUpdate {
		if merge := mergeImagePullSecrets(item.obj, live); merge != nil {
			// Like Velero: the imagePullSecrets of the dump are added (to
			// the default ServiceAccount of a new namespace, ...).
			item.action = actionUpdate
			item.merge = merge
			item.detail = "imagePullSecrets added"

			return
		}
	}

	switch {
	case rs.opts.existing != existingUpdate:
		item.action = actionDiffers
	case groupKind(item.obj) == gkCRD && rs.opts.updateCRDs:
		item.action = actionUpdate
	case clusterScoped:
		item.action = actionKept
	default:
		item.action = actionUpdate
	}
}

// mergeImagePullSecrets returns the ServiceAccount to apply if the dump
// has imagePullSecrets the live one lacks, nil otherwise. Only them: the
// other fields of a ServiceAccount that exists stay (token Secrets,
// workload identity annotations of the new cluster).
func mergeImagePullSecrets(dumped, live map[string]any) map[string]any {
	have := map[string]bool{}
	liveList, _ := live["imagePullSecrets"].([]any)

	for _, s := range liveList {
		m, _ := s.(map[string]any)
		have[str(m, "name")] = true
	}

	merged := slices.Clone(liveList)
	dumpList, _ := dumped["imagePullSecrets"].([]any)

	for _, s := range dumpList {
		m, _ := s.(map[string]any)
		if name := str(m, "name"); name != "" && !have[name] {
			merged = append(merged, map[string]any{"name": name})
			have[name] = true
		}
	}

	if len(merged) == len(liveList) {
		return nil
	}

	return map[string]any{
		"apiVersion":       "v1",
		"kind":             "ServiceAccount",
		fieldMetadata:      map[string]any{"name": objName(dumped), "namespace": objNamespace(dumped)},
		"imagePullSecrets": merged,
	}
}

// failOnDiffers: --existing=fail stops before writing if a resource exists
// with other content, or could not be checked.
func failOnDiffers(items []*restoreItem) error {
	differs, failed := 0, 0

	for _, item := range items {
		switch {
		case item.action == actionError:
			failed++
		case item.action == actionDiffers, item.action == actionKept,
			item.action == actionUpdate && item.merge == nil:
			differs++
		}
	}

	switch {
	case differs > 0:
		return fmt.Errorf("--existing=fail: %s with other content, nothing was written", countExisting(differs))
	case failed > 0:
		return fmt.Errorf("--existing=fail: %d resources could not be checked (see above), nothing was written", failed)
	}

	return nil
}

// dryRunItems checks creates and updates with a server-side dry-run.
// Items that need a CRD or namespace of this restore can not be checked.
func (rs *restorer) dryRunItems(ctx context.Context, items []*restoreItem) {
	for _, item := range items {
		if item.pending != "" || (item.action != actionCreate && item.action != actionUpdate) {
			continue
		}

		err := rs.write(ctx, item, true)
		if err != nil {
			item.detail = err.Error()
			item.action = actionError
		}
	}
}

// execute creates and updates. After the CRDs it waits until they are
// established and reads the API types again.
func (rs *restorer) execute(ctx context.Context, items []*restoreItem) {
	var createdCRDs []string

	crdsDone := false

	for _, item := range items {
		if !crdsDone && item.tier != tierCRD {
			crdsDone = true

			if len(createdCRDs) > 0 {
				rs.waitForCRDs(ctx, createdCRDs)
				rs.mapper.Reset()
			}
		}

		if item.action != actionCreate && item.action != actionUpdate {
			continue
		}

		err := rs.write(ctx, item, false)

		switch {
		case err != nil:
			item.action = actionError
			item.detail = err.Error()
		case groupKind(item.obj) == gkCRD:
			createdCRDs = append(createdCRDs, objName(item.obj))
		case item.action == actionUpdate && item.merge == nil:
			item.detail = rs.stillDiffers(ctx, item)
		}
	}
}

// stillDiffers compares an updated resource with the dump again. Server-side
// apply keeps the fields other field managers own (a field added with
// kubectl edit stays).
func (rs *restorer) stillDiffers(ctx context.Context, item *restoreItem) string {
	gvk := item.gvk()

	mapping, err := rs.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		return "reading it again: " + err.Error()
	}

	live, err := rs.resource(mapping, objNamespace(item.obj)).Get(ctx, objName(item.obj), meta.GetOptions{})
	if err != nil {
		return "reading it again: " + err.Error()
	}

	paths, err := differingFields(rs.norm, item.obj, live.Object)
	if err != nil || len(paths) == 0 {
		return ""
	}

	return "still differs, fields of other field managers: " + strings.Join(paths, ", ")
}

// write creates or updates the item with server-side apply, without force:
// a create and a later --existing=update are the same field manager, and a
// resource a controller created meanwhile (the default ServiceAccount of a
// new namespace) is merged, conflicts are reported.
func (rs *restorer) write(ctx context.Context, item *restoreItem, dryRun bool) error {
	mapping, err := rs.mappingFor(ctx, item)
	if err != nil {
		return err
	}

	var dry []string
	if dryRun {
		dry = []string{meta.DryRunAll}
	}

	res := rs.resource(mapping, objNamespace(item.obj))

	obj := item.obj
	if item.merge != nil {
		obj = item.merge
	}

	data, err := (&unstructured.Unstructured{Object: obj}).MarshalJSON()
	if err != nil {
		return fmt.Errorf("encoding: %w", err)
	}

	force := false

	_, err = res.Patch(ctx, objName(item.obj), types.ApplyPatchType, data, meta.PatchOptions{FieldManager: restoreFieldManager, Force: &force, DryRun: dry})

	return err //nolint:wrapcheck // reported per item
}

// mappingFor resolves the API resource of the item. Discovery may lag
// behind a CRD that is established: it retries until --crd-timeout.
func (rs *restorer) mappingFor(ctx context.Context, item *restoreItem) (*apimeta.RESTMapping, error) {
	gvk := item.gvk()
	deadline := time.Now().Add(rs.opts.crdTimeout)

	for {
		mapping, err := rs.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		if err == nil {
			return mapping, nil
		}

		if !apimeta.IsNoMatchError(err) || item.pending == "" || time.Now().After(deadline) {
			return nil, fmt.Errorf("mapping %s: %w", gvk, err)
		}

		if !sleepCtx(ctx, time.Second) {
			return nil, ctx.Err() //nolint:wrapcheck // the cancellation
		}

		rs.mapper.Reset()
	}
}

// sleepCtx sleeps d, false if ctx was cancelled.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (rs *restorer) resource(mapping *apimeta.RESTMapping, ns string) dynamic.ResourceInterface { //nolint:ireturn // the dynamic client offers the interface only
	res := rs.client.Resource(mapping.Resource)
	if mapping.Scope.Name() == apimeta.RESTScopeNameRoot {
		return res
	}

	return res.Namespace(ns)
}

// waitForCRDs waits until the CRDs are established (like kubectl wait
// --for condition=established). A CRD that is not, fails its resources.
func (rs *restorer) waitForCRDs(ctx context.Context, names []string) {
	deadline := time.Now().Add(rs.opts.crdTimeout)

	for _, name := range names {
		for {
			crd, err := rs.client.Resource(crdGVR).Get(ctx, name, meta.GetOptions{})
			if err == nil && crdEstablished(crd.Object) {
				break
			}

			if time.Now().After(deadline) {
				fmt.Fprintf(rs.out, "Warning: CRD %s is not established after %s\n", name, rs.opts.crdTimeout)
				break
			}

			if !sleepCtx(ctx, 500*time.Millisecond) {
				return
			}
		}
	}
}

func crdEstablished(obj map[string]any) bool {
	conditions, _ := stringMap(obj, "status")["conditions"].([]any)
	for _, c := range conditions {
		m, _ := c.(map[string]any)
		if str(m, "type") == "Established" && str(m, "status") == "True" {
			return true
		}
	}

	return false
}

func crdGroupKind(obj map[string]any) schema.GroupKind {
	spec := stringMap(obj, "spec")

	return schema.GroupKind{Group: str(spec, "group"), Kind: str(stringMap(spec, "names"), "kind")}
}

func (i *restoreItem) gvk() schema.GroupVersionKind {
	return (&unstructured.Unstructured{Object: i.obj}).GroupVersionKind()
}

// restoreNormOptions: normalize like a dump, with the CRDs of the cluster.
// Without the permission to list CRDs, custom resources may show as
// differing (quantities, defaults).
func restoreNormOptions(client dynamic.Interface, out io.Writer) (*normalize.Options, error) {
	norm := &normalize.Options{SecretsAsStringData: true}

	list, err := client.Resource(crdGVR).List(context.Background(), meta.ListOptions{})
	if apierrors.IsForbidden(err) {
		fmt.Fprintln(out, "Warning: cannot list CustomResourceDefinitions, custom resources may show as differing (quantities, defaults)")

		return norm, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to list CustomResourceDefinitions: %w", err)
	}

	crds := make([]normalize.Resource, 0, len(list.Items))
	for _, item := range list.Items {
		crds = append(crds, normalize.Resource{Object: item.Object, Source: "api-server"})
	}

	return norm.WithCRDs(crds), nil
}

// differingFields compares a resource of the dump with the live one after
// normalizing and cleaning both the same way. It returns the differing
// field paths (at most maxDifferingFields).
func differingFields(norm *normalize.Options, dumped, live map[string]any) ([]string, error) {
	a, err := comparableCopy(norm, dumped)
	if err != nil {
		return nil, err
	}

	b, err := comparableCopy(norm, live)
	if err != nil {
		return nil, err
	}

	var paths []string

	collectDiffPaths("", a, b, 0, &paths)
	sort.Strings(paths)

	if len(paths) > maxDifferingFields {
		paths = append(paths[:maxDifferingFields], "...")
	}

	return paths, nil
}

const (
	maxDifferingFields = 5
	maxDiffDepth       = 3
)

func comparableCopy(norm *normalize.Options, obj map[string]any) (map[string]any, error) {
	// A JSON round trip: objects decoded from YAML hold ints that
	// DeepCopy rejects, and both sides get the same number types.
	b, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("encoding: %w", err)
	}

	var c map[string]any

	err = json.Unmarshal(b, &c)
	if err != nil {
		return nil, fmt.Errorf("decoding: %w", err)
	}

	err = norm.Normalize(c)
	if err != nil {
		return nil, fmt.Errorf("normalizing: %w", err)
	}

	stripLastApplied(c)
	cleanForRestore(c)
	dropControllerFields(c)

	return c, nil
}

// controllerAnnotations are written by controllers after a create: a
// restored resource has other values than the dump without differing. And
// the copy kubectl apply (client-side) keeps, no desired state.
var controllerAnnotations = []string{
	"kubectl.kubernetes.io/last-applied-configuration",
	"deployment.kubernetes.io/revision",
	"pv.kubernetes.io/bind-completed",
	"pv.kubernetes.io/bound-by-controller",
	"pv.kubernetes.io/provisioned-by",
	"volume.beta.kubernetes.io/storage-provisioner",
	"volume.kubernetes.io/storage-provisioner",
}

// dropControllerFields removes, for the comparison only, what controllers
// write after a create.
func dropControllerFields(obj map[string]any) {
	metadata := objMetadata(obj)

	annotations := stringMap(metadata, "annotations")
	for _, a := range controllerAnnotations {
		delete(annotations, a)
	}

	if len(annotations) == 0 {
		delete(metadata, "annotations")
	}

	switch groupKind(obj) {
	case gkServiceAccount:
		// Legacy token Secrets, listed by the token controller.
		delete(obj, "secrets")
	case gkPVC:
		// Set when the PVC binds; a new PV has a new name.
		delete(stringMap(obj, "spec"), "volumeName")
	}
}

// collectDiffPaths appends the paths where a and b differ, down to
// maxDiffDepth levels of maps.
func collectDiffPaths(prefix string, a, b any, depth int, paths *[]string) {
	if reflect.DeepEqual(a, b) {
		return
	}

	am, aok := a.(map[string]any)
	bm, bok := b.(map[string]any)

	if !aok || !bok || depth >= maxDiffDepth {
		*paths = append(*paths, strings.TrimPrefix(prefix, "."))
		return
	}

	keys := map[string]bool{}
	for k := range am {
		keys[k] = true
	}

	for k := range bm {
		keys[k] = true
	}

	for k := range keys {
		collectDiffPaths(prefix+"."+k, am[k], bm[k], depth+1, paths)
	}
}

// report prints the counts per action, the differing and failed resources
// (all of them with --verbose), and what was left out.
func (rs *restorer) report(verb string, items []*restoreItem, leftOut map[string][]string, warnings []string) {
	counts := map[restoreAction]int{}

	for _, item := range items {
		counts[item.action]++

		show := rs.opts.render.verbose || item.action == actionError || item.action == actionDiffers || item.action == actionKept ||
			(item.action == actionUpdate && item.detail != "")
		if !show {
			continue
		}

		line := fmt.Sprintf("  %-20s %s", item.action, item.id())
		if item.detail != "" {
			line += ": " + item.detail
		}

		if item.pending != "" {
			line += " (not checked: " + item.pending + ")"
		}

		fmt.Fprintln(rs.out, line)
	}

	parts := make([]string, 0, len(counts))

	for _, a := range []restoreAction{actionCreate, actionUpdate, actionUnchanged, actionDiffers, actionKept, actionError} {
		if counts[a] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[a], a))
		}
	}

	if len(parts) == 0 {
		parts = append(parts, "nothing to do")
	}

	if verb == "Dry-run" {
		pending := 0

		for _, item := range items {
			if item.pending != "" {
				pending++
			}
		}

		if pending > 0 {
			parts = append(parts, fmt.Sprintf("%d of the creates not checked, their namespace or CRD is created by this restore", pending))
		}
	}

	fmt.Fprintf(rs.out, "%s: %s.\n", verb, strings.Join(parts, "; "))
	writeLeftOut(rs.out, leftOut, rs.opts.render.verbose)

	for _, w := range warnings {
		fmt.Fprintf(rs.out, "Warning: %s\n", w)
	}
}

func countExisting(n int) string {
	if n == 1 {
		return "1 resource exists"
	}

	return fmt.Sprintf("%d resources exist", n)
}

func restoreResult(items []*restoreItem, r restoreOpts) error {
	failed, differs := 0, 0

	for _, item := range items {
		switch item.action { //nolint:exhaustive // only failures count
		case actionError:
			failed++
		case actionDiffers, actionKept:
			differs++
		}
	}

	if failed > 0 {
		return fmt.Errorf("%d of %d resources failed (see above)", failed, len(items))
	}

	if r.strict && differs > 0 {
		return fmt.Errorf("--strict: %s with other content (see above)", countExisting(differs))
	}

	return nil
}
