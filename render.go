package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/guettli/kubenorm/normalize"
	"github.com/guettli/minisops"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

type renderOpts struct {
	verbose    bool
	sealedKeys []string
	crdsOnly   bool
	skipCRDs   bool
	// namespacesCSV / namespaces: --namespaces, the namespaces of the dump
	// to render. namespaceMapping / mapping: --namespace-mapping.
	namespacesCSV    string
	namespaces       []string
	namespaceMapping []string
	mapping          map[string]string
	// includeDistro / includeGitOps: --include-distro-managed,
	// --include-gitops (see ownership).
	includeDistro bool
	includeGitOps bool
	// out receives the YAML stream; nil: stdout (refused if a terminal).
	out io.Writer
	// summaryOut receives what was left out; nil: stderr.
	summaryOut io.Writer
}

func buildRenderCmd() *cobra.Command {
	var r renderOpts

	cmd := &cobra.Command{
		Use:   "render <dump-dir>",
		Short: "Write a dump as one YAML stream to restore it with kubectl apply --server-side",
		Long: "Write the resources of a dump (best made with --backup) as one YAML stream to stdout,\n" +
			"ready for 'kubectl apply --server-side -f -':\n\n" +
			"- Secrets are decrypted (SOPS: age identities like the sops CLI reads them, e.g. SOPS_AGE_KEY_FILE).\n" +
			"  SealedSecrets stay SealedSecrets (the controller unseals them), unless --sealed-secrets-key is given.\n" +
			"- Resources are ordered: CRDs, Namespaces, cluster-scoped resources, ServiceAccounts, Secrets,\n" +
			"  ConfigMaps, RBAC, Services, ..., the rest, and last webhooks and APIServices.\n" +
			"- Fields the api-server sets are removed (uid, resourceVersion, status, ownerReferences, the\n" +
			"  clusterIP of Services, ...).\n" +
			"- Resources a controller creates (controlling owner reference) and resources Kubernetes creates\n" +
			"  itself (Nodes, bootstrap RBAC, kube-root-ca.crt, ...) are left out; stderr counts them.\n\n" +
			"Custom resources need their CRDs established, so restore in two steps:\n\n" +
			"  dumpall render --crds-only DIR | kubectl apply --server-side -f -\n" +
			"  kubectl wait --for condition=established crd --all\n" +
			"  dumpall render --skip-crds DIR | kubectl apply --server-side -f -",
		SilenceUsage: true,
		Args:         cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return runRender(r, args[0])
		},
	}

	cmd.Flags().StringSliceVar(&r.sealedKeys, "sealed-secrets-key", nil, "Private key(s) of the Sealed Secrets controller (PEM, or the key Secrets as YAML): write SealedSecrets of the dump as Secrets")
	cmd.Flags().BoolVar(&r.crdsOnly, "crds-only", false, "Write only the CustomResourceDefinitions")
	cmd.Flags().BoolVar(&r.skipCRDs, "skip-crds", false, "Write everything but the CustomResourceDefinitions")
	cmd.Flags().StringVarP(&r.namespacesCSV, "namespaces", "n", "", "Render only the resources of these namespaces of the dump (comma-separated, globs); _cluster selects the cluster-scoped resources (CRDs, ClusterRoles, ...). A Namespace object counts as its namespace")
	cmd.Flags().StringSliceVar(&r.namespaceMapping, "namespace-mapping", nil, "Restore namespaces under another name, OLD:NEW (comma-separated or repeated), like velero restore --namespace-mappings. Changes the namespace of the resources, the Namespace objects, and the namespaces that bindings, PersistentVolumes, webhooks and APIServices refer to; not namespaces inside strings (DNS names in env values or ConfigMaps)")
	cmd.Flags().BoolVarP(&r.verbose, "verbose", "v", false, "List the resources that were left out, not only their count")
	addOwnershipFlags(cmd, &r)

	return cmd
}

// dumpFile is a file of the dump selected for rendering.
type dumpFile struct {
	path string
	data []byte
}

// renderObject is a resource of the dump with its restore order.
type renderObject struct {
	obj  map[string]any
	tier int
	key  string
}

func runRender(r renderOpts, dir string) error {
	if r.crdsOnly && r.skipCRDs {
		return errors.New("--crds-only and --skip-crds are mutually exclusive")
	}

	var err error

	r.namespaces, err = normalize.ParseNamespacesCSV(r.namespacesCSV)
	if err != nil {
		return fmt.Errorf("parsing --namespaces: %w", err)
	}

	r.mapping, err = parseNamespaceMapping(r.namespaceMapping)
	if err != nil {
		return err
	}

	out := r.out
	if out == nil {
		if isTerminal(os.Stdout) {
			return errors.New("render writes decrypted Secrets: pipe it to 'kubectl apply --server-side -f -' or redirect it to a file")
		}

		out = os.Stdout
	}

	summaryOut := r.summaryOut
	if summaryOut == nil {
		summaryOut = os.Stderr
	}

	meta, err := readDumpMeta(dir)
	if err != nil {
		return fmt.Errorf("%s is no dump of dumpall: %w", dir, err)
	}

	if !meta.Backup {
		fmt.Fprintf(summaryOut, "Warning: %s was not made with --backup: it may lack Secrets, resources or fields.\n", dir)
	}

	if len(meta.Unlisted) > 0 {
		fmt.Fprintf(summaryOut, "Warning: the dump lacks resource types that could not be listed: %s\n", strings.Join(meta.Unlisted, ", "))
	}

	objects, leftOut, warnings, err := readRenderObjects(dir, r)
	if err != nil {
		return err
	}

	var buf bytes.Buffer

	written := 0

	for _, o := range objects {
		isCRD := o.tier == tierCRD
		if (r.crdsOnly && !isCRD) || (r.skipCRDs && isCRD) {
			continue
		}

		b, err := encodeYAML(o.obj)
		if err != nil {
			return fmt.Errorf("%s: %w", o.key, err)
		}

		buf.WriteString("---\n")
		buf.Write(b)

		written++
	}

	// Write all at once: an error above must not leave half a stream.
	_, err = out.Write(buf.Bytes())
	if err != nil {
		return fmt.Errorf("writing: %w", err)
	}

	fmt.Fprintf(summaryOut, "Rendered %d resources.\n", written)
	writeLeftOut(summaryOut, leftOut, r.verbose)

	for _, w := range warnings {
		fmt.Fprintf(summaryOut, "Warning: %s\n", w)
	}

	return nil
}

func isTerminal(f *os.File) bool {
	return term.IsTerminal(int(f.Fd()))
}

func writeLeftOut(w io.Writer, leftOut map[string][]string, verbose bool) {
	if len(leftOut) == 0 {
		return
	}

	reasons := make([]string, 0, len(leftOut))
	for reason := range leftOut {
		reasons = append(reasons, reason)
	}

	sort.Strings(reasons)

	if verbose {
		fmt.Fprintln(w, "Left out:")
	} else {
		fmt.Fprintln(w, "Left out (--verbose lists them):")
	}

	for _, reason := range reasons {
		fmt.Fprintf(w, "  %5d  %s\n", len(leftOut[reason]), reason)

		if verbose {
			sort.Strings(leftOut[reason])

			for _, rel := range leftOut[reason] {
				fmt.Fprintf(w, "           %s\n", rel)
			}
		}
	}
}

func readRenderObjects(dir string, r renderOpts) ([]renderObject, map[string][]string, []string, error) {
	var (
		objects  []renderObject
		warnings []string
		files    []dumpFile
	)

	leftOut := make(map[string][]string)
	dumpNamespaces := map[string]struct{}{}
	owners := &ownership{includeDistro: r.includeDistro, includeGitOps: r.includeGitOps}

	err := walkDumpFiles(dir, func(p string) error {
		if filepath.Base(p) == dumpMetaFileName || !strings.HasSuffix(p, ".yaml") {
			return nil
		}

		b, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("reading %s: %w", p, err)
		}

		// Select before decrypting: Secrets of other namespaces may need
		// keys that are not at hand. Metadata is never encrypted.
		raw, err := decodeK8sYAML(b)
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}

		if raw == nil {
			return nil
		}

		dumpNamespaces[dumpNamespace(raw)] = struct{}{}

		// The owners of the whole dump: a selected namespace may hold the
		// resources of an owner in another one.
		owners.add(raw)

		if renderSelected(raw, r.namespaces) {
			files = append(files, dumpFile{path: p, data: b})
		}

		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}

	type decoded struct {
		obj    map[string]any
		rel    string
		reason string
	}

	all := make([]decoded, 0, len(files))
	owners.comesBack = map[string]bool{}

	// Pass 1: what Kubernetes, the distribution or GitOps rebuild. A
	// resource that is restored, or that GitOps or the distribution create
	// again, comes back: what its operator renders is left out in pass 2.
	for _, f := range files {
		b, err := decryptForRender(f.path, f.data, r.sealedKeys)
		if err != nil {
			return nil, nil, nil, err
		}

		obj, err := decodeK8sYAML(b)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%s: %w", f.path, err)
		}

		rel, _ := filepath.Rel(dir, f.path)
		d := decoded{obj: obj, rel: rel, reason: leaveOutReason(obj)}

		if d.reason == "" {
			d.reason = owners.managedReason(obj)

			if uid := str(objMetadata(obj), "uid"); uid != "" {
				owners.comesBack[uid] = true
			}
		}

		all = append(all, d)
	}

	for _, d := range all {
		obj, rel, reason := d.obj, d.rel, d.reason
		if reason == "" {
			reason = owners.ownedReason(obj)
		}

		if reason != "" {
			leftOut[reason] = append(leftOut[reason], rel)

			continue
		}

		if w := restoreWarning(obj); w != "" {
			warnings = append(warnings, rel+": "+w)
		}

		err = checkSealedSecretMapping(obj, r.mapping)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%s: %w", rel, err)
		}

		cleanForRestore(obj)

		if mapNamespaces(obj, r.mapping) && objNamespace(obj) == "" && groupKind(obj) != gkNamespace {
			warnings = append(warnings, rel+": refers to a mapped namespace; applied to the cluster of the dump, it changes the original "+objName(obj)+" (it is cluster-scoped)")
		}

		objects = append(objects, renderObject{obj: obj, tier: restoreTier(obj), key: rel})
	}

	warnings = append(warnings, unmatchedNamespaceWarnings(dumpNamespaces, r)...)

	if len(r.mapping) > 0 {
		err = checkUniqueAfterMapping(objects)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	sort.SliceStable(objects, func(i, j int) bool {
		if objects[i].tier != objects[j].tier {
			return objects[i].tier < objects[j].tier
		}

		return objects[i].key < objects[j].key
	})

	sort.Strings(warnings)

	return objects, leftOut, warnings, nil
}

// restoreWarning tells what needs care when the resource is restored.
func restoreWarning(obj map[string]any) string {
	if groupKind(obj) != gkPersistentVolume {
		return ""
	}

	spec := stringMap(obj, "spec")

	var notes []string

	if str(spec, "persistentVolumeReclaimPolicy") == "Delete" {
		notes = append(notes, "reclaimPolicy Delete: if the old cluster still runs, both clusters use the same volume, deleting the PVC in either one deletes the data")
	}

	if spec["nodeAffinity"] != nil {
		notes = append(notes, "nodeAffinity: the volume is bound to nodes of the old cluster")
	}

	return strings.Join(notes, "; ")
}

func decryptForRender(p string, b []byte, sealedKeys []string) ([]byte, error) {
	switch {
	case isDumpallSealed(p, b):
		if len(sealedKeys) == 0 {
			return b, nil
		}

		out, err := unsealToSecret(b, sealedKeys)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}

		return out, nil
	case isSopsEncrypted(b):
		out, err := minisops.DecryptYAML(b)
		if err != nil {
			return nil, fmt.Errorf("sops decrypt %s (age identities are read like the sops CLI does, e.g. SOPS_AGE_KEY_FILE): %s", p, redactDecryptError(err)) //nolint:err113 // the cause is redacted on purpose
		}

		return out, nil
	}

	return b, nil
}

// Restore order. CRDs and Namespaces first; what pods mount or use
// (ServiceAccounts, Secrets, ConfigMaps, RBAC, PVCs, Services) before the
// workloads; webhooks and APIServices last, they would block or break the
// applies before their backends run.
const (
	tierCRD = iota
	tierNamespace
	tierClusterScoped
	tierNamespacedBase
	tierNamespacedConfig
	tierNamespacedRest
	tierLast
)

var tierByGroupKind = map[string]int{
	gkCRD:                                   tierCRD,
	gkNamespace:                             tierNamespace,
	gkServiceAccount:                        tierNamespacedBase,
	gkSecret:                                tierNamespacedBase,
	gkConfigMap:                             tierNamespacedBase,
	"/ResourceQuota":                        tierNamespacedBase,
	"/LimitRange":                           tierNamespacedBase,
	"rbac.authorization.k8s.io/Role":        tierNamespacedConfig,
	"rbac.authorization.k8s.io/RoleBinding": tierNamespacedConfig,
	gkPVC:                                   tierNamespacedConfig,
	gkService:                               tierNamespacedConfig,
	"/Endpoints":                            tierNamespacedConfig,
	"discovery.k8s.io/EndpointSlice":        tierNamespacedConfig,
	"admissionregistration.k8s.io/ValidatingWebhookConfiguration":   tierLast,
	"admissionregistration.k8s.io/MutatingWebhookConfiguration":     tierLast,
	"admissionregistration.k8s.io/ValidatingAdmissionPolicy":        tierLast,
	"admissionregistration.k8s.io/ValidatingAdmissionPolicyBinding": tierLast,
	"admissionregistration.k8s.io/MutatingAdmissionPolicy":          tierLast,
	"admissionregistration.k8s.io/MutatingAdmissionPolicyBinding":   tierLast,
	gkAPIService: tierLast,
}

const (
	gkService          = "/Service"
	gkPersistentVolume = "/PersistentVolume"
	gkPVC              = "/PersistentVolumeClaim"
	gkConfigMap        = "/ConfigMap"
	gkServiceAccount   = "/ServiceAccount"
	gkAPIService       = "apiregistration.k8s.io/APIService"
	gkSecret           = "/Secret"
	gkPod              = "/Pod"
	gkJob              = "batch/Job"
)

func groupKind(obj map[string]any) string {
	apiVersion, _ := obj["apiVersion"].(string)
	kind, _ := obj["kind"].(string)

	group, _, found := strings.Cut(apiVersion, "/")
	if !found {
		group = ""
	}

	return group + "/" + kind
}

func restoreTier(obj map[string]any) int {
	if tier, ok := tierByGroupKind[groupKind(obj)]; ok {
		return tier
	}

	if objNamespace(obj) == "" {
		return tierClusterScoped
	}

	return tierNamespacedRest
}

func objMetadata(obj map[string]any) map[string]any {
	m, _ := obj[fieldMetadata].(map[string]any)

	return m
}

func objNamespace(obj map[string]any) string {
	ns, _ := objMetadata(obj)["namespace"].(string)

	return ns
}

func objName(obj map[string]any) string {
	name, _ := objMetadata(obj)["name"].(string)

	return name
}

// str returns m[key] if it is a string, else "" (a missing key is nil, not "").
func str(m map[string]any, key string) string {
	v, _ := m[key].(string)

	return v
}

func stringMap(m map[string]any, key string) map[string]any {
	v, _ := m[key].(map[string]any)

	return v
}

// derivedKinds are created by their owning controller from the owner's
// spec, they hold no state of their own: with a controlling owner
// reference they are left out. Other owned resources are kept without the
// owner reference, the controller adopts them again: state (operator
// generated Secrets, CA certificates, Machines, ...), and what an operator
// renders if its owner does not come back (see ownership.ownedReason).
var derivedKinds = map[string]bool{
	gkPod:                            true,
	"apps/ReplicaSet":                true,
	"apps/ControllerRevision":        true,
	"/Endpoints":                     true,
	"discovery.k8s.io/EndpointSlice": true,
	"coordination.k8s.io/Lease":      true,
	"autoscaling.k8s.io/VerticalPodAutoscalerCheckpoint": true,
}

// certManagerRequests are the steps of issuing a certificate. With or
// without owner (a stuck Challenge may be owned by its ClusterIssuer only),
// cert-manager creates them again for a Certificate that needs it.
var certManagerRequests = map[string]bool{
	"cert-manager.io/CertificateRequest": true,
	"acme.cert-manager.io/Order":         true,
	"acme.cert-manager.io/Challenge":     true,
}

// systemObjects are created by the installer or the control plane of a
// cluster (kubeadm, k3s, the api-server). A new cluster has its own; the
// old ones would break it (old CA, old join tokens, ...). Namespace/name.
var systemObjects = map[string]bool{
	"/ConfigMap kube-system/kubeadm-config":                                       true,
	"/ConfigMap kube-system/kubelet-config":                                       true,
	"/ConfigMap kube-system/kube-proxy":                                           true,
	"/ConfigMap kube-public/cluster-info":                                         true,
	"/ConfigMap kube-system/extension-apiserver-authentication":                   true,
	"/ConfigMap kube-system/kube-apiserver-legacy-service-account-token-tracking": true,
	"/Secret kube-system/k3s-serving":                                             true,
	"/Secret kube-system/k3s-etcd-snapshot-extra-metadata":                        true,
	"/ConfigMap kube-system/k3s-etcd-snapshots":                                   true,
	"/ConfigMap kube-system/k3s-etcd-snapshot-extra-metadata":                     true,
}

// leaveOutReason tells why a resource is not restored, "" if it is.
func leaveOutReason(obj map[string]any) string {
	gk := groupKind(obj)
	metadata := objMetadata(obj)
	labels := stringMap(metadata, "labels")
	annotations := stringMap(metadata, "annotations")
	name := objName(obj)

	if reason := runtimeReason(obj, gk); reason != "" {
		return reason
	}

	switch {
	case derivedKinds[gk] && hasControllerOwner(metadata):
		return "created by its controller from the owner (Pod, ReplicaSet, ... with a controlling owner reference)"
	case gk == gkJob && hasControllerOwnerKind(metadata, "CronJob"):
		return "Job of a CronJob: the CronJob creates the next one"
	case certManagerRequests[gk]:
		return "cert-manager request (CertificateRequest, Order, Challenge): cert-manager requests again from the Certificate"
	case gk == "coordination.k8s.io/Lease":
		return "Lease: leader election and node heartbeats, runtime state"
	case str(labels, "kubernetes.io/bootstrapping") == "rbac-defaults":
		return "RBAC bootstrapped by the api-server (kubernetes.io/bootstrapping=rbac-defaults)"
	case str(annotations, "apf.kubernetes.io/autoupdate-spec") == valueTrue:
		return "API Priority and Fairness defaults of the api-server (apf.kubernetes.io/autoupdate-spec)"
	case gk == gkAPIService && str(labels, "kube-aggregator.kubernetes.io/automanaged") != "":
		return "APIService of a built-in or CRD group (kube-aggregator.kubernetes.io/automanaged)"
	case str(labels, "addonmanager.kubernetes.io/mode") != "":
		return "managed by the addon manager of the cluster (addonmanager.kubernetes.io/mode)"
	case systemObjects[gk+" "+objNamespace(obj)+"/"+name],
		gk == gkSecret && str(obj, "type") == "bootstrap.kubernetes.io/token",
		gk == gkSecret && strings.HasSuffix(name, ".node-password.k3s"):
		return "created by the installer or control plane of the cluster (kubeadm, k3s, bootstrap tokens)"
	case gk == "networking.k8s.io/ServiceCIDR" && name == kubernetesService.Name:
		return "ServiceCIDR kubernetes: created by the api-server from its flags"
	case gk == gkConfigMap && name == "kube-root-ca.crt":
		return "kube-root-ca.crt: published by the api-server in every namespace"
	case gk == gkService && objNamespace(obj) == kubernetesService.Namespace && name == kubernetesService.Name:
		return "Service default/kubernetes: managed by the api-server"
	}

	return ""
}

// runtimeReason: resources that are runtime state, or finished work that
// must not run again.
func runtimeReason(obj map[string]any, gk string) string {
	status := stringMap(obj, "status")

	switch {
	case gk == "/Node" || gk == "storage.k8s.io/CSINode":
		return "Node, CSINode: registered by the kubelet"
	case strings.HasPrefix(gk, "metrics.k8s.io/"):
		return "metrics.k8s.io: read-only"
	case gk == "/Event" || gk == "events.k8s.io/Event" || gk == "/ComponentStatus":
		return "Event, ComponentStatus: runtime state"
	case gk == "networking.k8s.io/IPAddress":
		return "IPAddress: the allocation of a Service IP, the api-server allocates it again"
	case gk == "k3s.cattle.io/ETCDSnapshotFile":
		return "ETCDSnapshotFile: k3s records of etcd snapshots"
	case gk == "postgresql.cnpg.io/Backup" && status["phase"] != nil:
		return "CloudNativePG Backup that ran: restored, it would take a new backup (the backups stay in the object store)"
	case gk == gkJob && jobFinished(status):
		return "finished Job (Complete or Failed): it would run again"
	case gk == gkPod && (str(status, "phase") == "Succeeded" || str(status, "phase") == "Failed"):
		return "finished Pod (Succeeded or Failed): it would run again"
	}

	return ""
}

func jobFinished(status map[string]any) bool {
	conditions, _ := status["conditions"].([]any)
	for _, c := range conditions {
		m, _ := c.(map[string]any)
		if t := str(m, "type"); (t == "Complete" || t == "Failed") && str(m, "status") == "True" {
			return true
		}
	}

	return false
}

func hasControllerOwner(metadata map[string]any) bool {
	return hasControllerOwnerKind(metadata, "")
}

// hasControllerOwnerKind: a controlling owner reference of kind (any kind
// if empty).
func hasControllerOwnerKind(metadata map[string]any, kind string) bool {
	refs, _ := metadata["ownerReferences"].([]any)
	for _, ref := range refs {
		m, _ := ref.(map[string]any)
		if controller, _ := m["controller"].(bool); controller && (kind == "" || str(m, "kind") == kind) {
			return true
		}
	}

	return false
}

// serverSetMetadata are the metadata fields the api-server sets; a restore
// must not send them (a stale uid or resourceVersion fails the apply).
var serverSetMetadata = []string{
	"uid", "resourceVersion", "creationTimestamp", "generation", "managedFields",
	"selfLink", "deletionTimestamp", "deletionGracePeriodSeconds",
	// The owners are restored with new uids; a stale owner reference lets
	// the garbage collector delete the object.
	"ownerReferences",
}

// cleanForRestore removes what the api-server sets or what would not fit
// a new cluster.
func cleanForRestore(obj map[string]any) {
	metadata := objMetadata(obj)
	for _, field := range serverSetMetadata {
		delete(metadata, field)
	}

	delete(obj, "status")

	spec := stringMap(obj, "spec")

	switch groupKind(obj) {
	case gkService:
		// The cluster IP comes from the service CIDR of the new cluster.
		if ip, _ := spec["clusterIP"].(string); ip != "None" {
			delete(spec, "clusterIP")
			delete(spec, "clusterIPs")
		}
	case gkPersistentVolume:
		claimRef := stringMap(spec, "claimRef")
		delete(claimRef, "uid")
		delete(claimRef, "resourceVersion")
	case gkPod:
		// A pod without owner: the scheduler picks a node of the new cluster.
		delete(spec, "nodeName")
	case gkSecret:
		// The token controller writes a new token, signed by the new cluster.
		// The uid of the ServiceAccount is new: with the old one the token
		// controller deletes the Secret.
		if t, _ := obj["type"].(string); t == "kubernetes.io/service-account-token" {
			delete(obj, "data")
			delete(obj, "stringData")
			delete(stringMap(metadata, "annotations"), "kubernetes.io/service-account.uid")
		}
	case gkPVC:
		// The node of the old cluster.
		delete(stringMap(metadata, "annotations"), "volume.kubernetes.io/selected-node")
	case gkJob:
		cleanJobForRestore(spec)
	case "rbac.authorization.k8s.io/ClusterRole":
		// The controller fills the rules of an aggregated ClusterRole.
		if _, ok := obj["aggregationRule"]; ok {
			delete(obj, "rules")
		}
	}
}

// cleanJobForRestore removes the selector and labels the api-server
// generates from the uid of a Job; it rejects them for a new Job.
func cleanJobForRestore(spec map[string]any) {
	if manual, _ := spec["manualSelector"].(bool); manual {
		return
	}

	delete(spec, "selector")

	labels := stringMap(stringMap(stringMap(spec, "template"), fieldMetadata), "labels")
	for _, label := range []string{"controller-uid", "batch.kubernetes.io/controller-uid", "job-name", "batch.kubernetes.io/job-name"} {
		delete(labels, label)
	}
}
