package main

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
)

// Ownership: resources another controller rebuilds on the new cluster are
// left out of a restore. Restoring them would fight that controller or
// restore an old version that the controller does not repair (the k3s
// deploy controller re-applies a manifest only when the file changes).
//
//   - Distribution: k3s deploys its packaged components (coredns,
//     metrics-server, local-path, ...) from its manifests directory.
//   - GitOps: Flux and Argo CD apply what is in Git again.
//   - Helm controllers: a Flux HelmRelease or a k3s HelmChart installs its
//     chart again; the Helm release records of the old cluster would make
//     the controller believe the release is installed.

const (
	annotationObjectsetOwnerGVK = "objectset.rio.cattle.io/owner-gvk"
	annotationHelmReleaseName   = "meta.helm.sh/release-name"
	annotationHelmReleaseNS     = "meta.helm.sh/release-namespace"
	annotationArgoTrackingID    = "argocd.argoproj.io/tracking-id"
	labelFluxKustomizationName  = "kustomize.toolkit.fluxcd.io/name"
	labelFluxKustomizationNS    = "kustomize.toolkit.fluxcd.io/namespace"
	labelFluxHelmReleaseName    = "helm.toolkit.fluxcd.io/name"
	labelFluxHelmReleaseNS      = "helm.toolkit.fluxcd.io/namespace"
	gkK3sAddon                  = "k3s.cattle.io/Addon"
	gkK3sHelmChart              = "helm.cattle.io/HelmChart"
	gkFluxHelmRelease           = "helm.toolkit.fluxcd.io/HelmRelease"
	gkCRD                       = "apiextensions.k8s.io/CustomResourceDefinition"
	gkSealedSecret              = "bitnami.com/SealedSecret" //nolint:gosec // a kind, no credential
	secretTypeHelmRelease       = "helm.sh/release.v1"       //nolint:gosec // a Secret type, no credential
)

const reasonK3sDeployed = "deployed by k3s from its manifests directory (Addons): the new cluster deploys its own version"

// ownerClass tells which flag brings the resources of an owner back.
type ownerClass int

const (
	ownerDistro ownerClass = iota
	ownerGitOps
	// ownerController: a Helm controller that is part of neither, e.g. a
	// HelmChart applied by hand. It installs the chart again in any case.
	ownerController
)

// helmRelease is a Helm release a controller installs: the resources and
// the release records are left out with the controller's object.
type helmRelease struct {
	class ownerClass
	owner string
}

// ownership decides which resources a controller of the new cluster
// rebuilds.
type ownership struct {
	includeDistro bool
	includeGitOps bool
	// releases by "namespace/release" of the resources
	// (meta.helm.sh/release-namespace) and of the release records.
	releases       map[string]helmRelease
	releaseRecords map[string]helmRelease
	// comesBack: uids of the resources of the dump that are restored, or
	// that GitOps or the distribution create again. See ownedReason.
	comesBack map[string]bool
}

// keptFromGitOps: what Helm or GitOps manage but a restore keeps.
// Namespaces and CRDs: the other restored resources need them before Flux
// runs. Secrets, PVCs and PVs: state a new install would not recreate the
// same (a generated password, the volume of the data).
var keptFromGitOps = map[string]bool{
	gkNamespace:        true,
	gkCRD:              true,
	gkSecret:           true,
	gkPVC:              true,
	gkPersistentVolume: true,
}

// regeneratedKinds are rendered by an operator from its custom resource
// (the Services, RBAC and workloads of a CNPG Cluster, ...): with a
// controlling owner that comes back, they are left out. Custom resources
// owned by custom resources are kept: they may hold state outside the
// cluster (Cluster API Machines, Crossplane managed resources).
var regeneratedKinds = map[string]bool{
	gkService:                               true,
	gkServiceAccount:                        true,
	"rbac.authorization.k8s.io/Role":        true,
	"rbac.authorization.k8s.io/RoleBinding": true,
	"apps/Deployment":                       true,
	"apps/StatefulSet":                      true,
	"apps/DaemonSet":                        true,
	gkJob:                                   true,
	"batch/CronJob":                         true,
	"policy/PodDisruptionBudget":            true,
	"networking.k8s.io/Ingress":             true,
	"networking.k8s.io/NetworkPolicy":       true,
	"autoscaling/HorizontalPodAutoscaler":   true,
	"monitoring.coreos.com/ServiceMonitor":  true,
	"monitoring.coreos.com/PodMonitor":      true,
	"monitoring.coreos.com/PrometheusRule":  true,
	"gateway.networking.k8s.io/HTTPRoute":   true,
	"cert-manager.io/Certificate":           true,
}

// add records the releases the HelmReleases and HelmCharts of the dump
// install. Call it for every resource of the dump before managedReason.
func (o *ownership) add(obj map[string]any) {
	gk := groupKind(obj)
	if gk != gkFluxHelmRelease && gk != gkK3sHelmChart {
		return
	}

	if o.releases == nil {
		o.releases = map[string]helmRelease{}
		o.releaseRecords = map[string]helmRelease{}
	}

	ns := objNamespace(obj)
	name := objName(obj)
	spec := stringMap(obj, "spec")
	target := str(spec, "targetNamespace")

	if gk == gkK3sHelmChart {
		// helm-controller of k3s: release NAME, installed and recorded in
		// targetNamespace (default: the namespace of the HelmChart).
		if target == "" {
			target = ns
		}

		r := helmRelease{class: ownerController, owner: "k3s HelmChart " + ns + "/" + name}
		if o.distroReason(obj) != "" {
			r.class = ownerDistro
		}

		o.releases[target+"/"+name] = r
		o.releaseRecords[target+"/"+name] = r

		return
	}

	r := helmRelease{class: ownerGitOps, owner: "Flux HelmRelease " + ns + "/" + name}
	status := stringMap(obj, "status")

	// Flux helm-controller: release name spec.releaseName, else
	// [targetNamespace-]name (shortened with a hash if longer than 53
	// characters); records in storageNamespace (default: the namespace of
	// the HelmRelease). status.history has the names it used.
	release := str(spec, "releaseName")
	if release == "" {
		release = name
		if target != "" {
			release = target + "-" + name
		}
	}

	if target == "" {
		target = ns
	}

	storage := str(status, "storageNamespace")
	if storage == "" {
		storage = str(spec, "storageNamespace")
	}

	if storage == "" {
		storage = ns
	}

	o.releases[target+"/"+release] = r
	o.releaseRecords[storage+"/"+release] = r

	history, _ := status["history"].([]any)
	for _, h := range history {
		m, _ := h.(map[string]any)
		if hn, hns := str(m, "name"), str(m, "namespace"); hn != "" && hns != "" {
			o.releases[hns+"/"+hn] = r
			o.releaseRecords[storage+"/"+hn] = r
		}
	}
}

// managedReason tells why a controller of the new cluster rebuilds obj:
// the distribution, a Helm controller or GitOps. "" if none does, or the
// flags bring it back.
func (o *ownership) managedReason(obj map[string]any) string {
	if reason := o.distroReason(obj); reason != "" {
		if o.includeDistro {
			return ""
		}

		return reason + " (--include-distro-managed restores it)"
	}

	if reason, class := o.releaseRecordReason(obj); reason != "" {
		return o.unlessIncluded(reason, class)
	}

	if keptFromGitOps[groupKind(obj)] {
		return ""
	}

	if reason, class := o.helmReason(obj); reason != "" {
		return o.unlessIncluded(reason, class)
	}

	if reason := gitOpsReason(obj); reason != "" && !o.includeGitOps {
		return reason + " (--include-gitops restores it)"
	}

	return ""
}

func (o *ownership) unlessIncluded(reason string, class ownerClass) string {
	switch {
	case class == ownerDistro && o.includeDistro, class == ownerGitOps && o.includeGitOps:
		return ""
	case class == ownerDistro:
		return reason + " (--include-distro-managed restores it)"
	case class == ownerGitOps:
		return reason + " (--include-gitops restores it)"
	}

	return reason
}

// ownedReason: a resource of a kind an operator renders, whose controlling
// owner comes back (restored, or created again by GitOps or the
// distribution). Call it after comesBack is set.
func (o *ownership) ownedReason(obj map[string]any) string {
	if !regeneratedKinds[groupKind(obj)] {
		return ""
	}

	refs, _ := objMetadata(obj)["ownerReferences"].([]any)
	for _, ref := range refs {
		m, _ := ref.(map[string]any)
		if controller, _ := m["controller"].(bool); controller && o.comesBack[str(m, "uid")] {
			return "rendered by the operator of its owner (" + str(m, "kind") + ", restored or created again): the operator creates it again"
		}
	}

	return ""
}

// distroReason: resources k3s deploys from its manifests directory
// (/var/lib/rancher/k3s/server/manifests), and the Addon objects that
// record them.
func (o *ownership) distroReason(obj map[string]any) string {
	if groupKind(obj) == gkK3sAddon {
		return reasonK3sDeployed
	}

	annotations := stringMap(objMetadata(obj), "annotations")
	if strings.HasPrefix(str(annotations, annotationObjectsetOwnerGVK), "k3s.cattle.io/") {
		return reasonK3sDeployed
	}

	return ""
}

// releaseRecordReason: the Helm release records (Secrets of type
// helm.sh/release.v1, also sealed) of a release a controller of the dump
// installs. With them the controller would take the release as installed.
func (o *ownership) releaseRecordReason(obj map[string]any) (string, ownerClass) {
	var secretType, release string

	switch groupKind(obj) {
	case gkSecret:
		secretType = str(obj, "type")
		release = str(stringMap(objMetadata(obj), "labels"), "name")
	case gkSealedSecret:
		template := stringMap(stringMap(obj, "spec"), "template")
		secretType = str(template, "type")
		release = str(stringMap(stringMap(template, fieldMetadata), "labels"), "name")
	default:
		return "", 0
	}

	if secretType != secretTypeHelmRelease {
		return "", 0
	}

	if r, ok := o.releaseRecords[objNamespace(obj)+"/"+release]; ok {
		return "Helm release record of " + r.owner + ": the controller installs the release again", r.class
	}

	return "", 0
}

// helmReason: resources of a Helm release that a HelmRelease or HelmChart
// of the dump installs.
func (o *ownership) helmReason(obj map[string]any) (string, ownerClass) {
	annotations := stringMap(objMetadata(obj), "annotations")

	name := str(annotations, annotationHelmReleaseName)
	if name == "" {
		return "", 0
	}

	if r, ok := o.releases[str(annotations, annotationHelmReleaseNS)+"/"+name]; ok {
		return "installed by " + r.owner + ": the controller installs it again", r.class
	}

	return "", 0
}

// gitOpsReason: resources Flux or Argo CD apply from Git.
func gitOpsReason(obj map[string]any) string {
	metadata := objMetadata(obj)
	labels := stringMap(metadata, "labels")

	if name := str(labels, labelFluxKustomizationName); name != "" {
		return fmt.Sprintf("managed by Flux Kustomization %s/%s", str(labels, labelFluxKustomizationNS), name)
	}

	if name := str(labels, labelFluxHelmReleaseName); name != "" {
		return fmt.Sprintf("managed by Flux HelmRelease %s/%s", str(labels, labelFluxHelmReleaseNS), name)
	}

	// APP:GROUP/KIND:NAMESPACE/NAME, with annotation tracking (default
	// since Argo CD 3.0).
	if id := str(stringMap(metadata, "annotations"), annotationArgoTrackingID); id != "" {
		app, _, _ := strings.Cut(id, ":")
		return "managed by Argo CD Application " + app
	}

	return ""
}

func addOwnershipFlags(cmd *cobra.Command, r *renderOpts) {
	cmd.Flags().BoolVar(&r.includeDistro, "include-distro-managed", false, "Also restore what the distribution deploys itself (k3s Addons: coredns, metrics-server, local-path, ...; the Helm charts of k3s HelmCharts). Left out by default, the new cluster deploys its own version")
	cmd.Flags().BoolVar(&r.includeGitOps, "include-gitops", false, "Also restore what Flux or Argo CD manage (labels kustomize.toolkit.fluxcd.io/name, helm.toolkit.fluxcd.io/name, annotation argocd.argoproj.io/tracking-id) and the Helm releases of Flux HelmReleases. Left out by default, GitOps applies them again from Git; their Namespaces and CRDs are restored in any case")
}
