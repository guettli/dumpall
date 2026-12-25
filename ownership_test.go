package main

import (
	"strings"
	"testing"

	"github.com/guettli/kubenorm/normalize"
)

func TestManagedReason(t *testing.T) {
	t.Parallel()

	// The dump: an owner, a k3s HelmChart and a Flux HelmRelease.
	dump := []string{
		"apiVersion: helm.cattle.io/v1\nkind: HelmChart\nmetadata: {name: traefik, namespace: kube-system, annotations: {objectset.rio.cattle.io/owner-gvk: \"k3s.cattle.io/v1, Kind=Addon\"}}",
		"apiVersion: helm.cattle.io/v1\nkind: HelmChart\nmetadata: {name: mine, namespace: kube-system}\nspec: {targetNamespace: apps}",
		"apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\nmetadata: {name: podinfo, namespace: flux-system}\nspec: {targetNamespace: web}",
		"apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\nmetadata: {name: very-long, namespace: flux-system}\nspec: {targetNamespace: web}\nstatus: {history: [{name: shortened-abc123, namespace: web}]}",
	}

	tests := []struct {
		in                     string
		distro, gitops, wantIn bool
	}{
		// k3s.
		{in: "apiVersion: k3s.cattle.io/v1\nkind: Addon\nmetadata: {name: coredns, namespace: kube-system}"},
		{in: "apiVersion: k3s.cattle.io/v1\nkind: Addon\nmetadata: {name: coredns, namespace: kube-system}", distro: true, wantIn: true},
		{in: "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: coredns, namespace: kube-system, annotations: {objectset.rio.cattle.io/owner-gvk: \"k3s.cattle.io/v1, Kind=Addon\"}}"},
		{in: "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: coredns-custom, namespace: kube-system}", wantIn: true},
		{in: "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: traefik, namespace: kube-system, annotations: {meta.helm.sh/release-name: traefik, meta.helm.sh/release-namespace: kube-system}}"},
		{in: "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: traefik, namespace: kube-system, annotations: {meta.helm.sh/release-name: traefik, meta.helm.sh/release-namespace: kube-system}}", distro: true, wantIn: true},
		{in: "apiVersion: v1\nkind: Secret\ntype: helm.sh/release.v1\nmetadata: {name: sh.helm.release.v1.traefik.v1, namespace: kube-system, labels: {owner: helm, name: traefik}}"},
		// A HelmChart applied by hand: its controller installs it again in any case.
		{in: "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: d, namespace: apps, annotations: {meta.helm.sh/release-name: mine, meta.helm.sh/release-namespace: apps}}", distro: true, gitops: true},
		// A Helm release nobody manages: restored.
		{in: "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: d, namespace: apps, annotations: {meta.helm.sh/release-name: other, meta.helm.sh/release-namespace: apps}}", wantIn: true},
		{in: "apiVersion: v1\nkind: Secret\ntype: helm.sh/release.v1\nmetadata: {name: sh.helm.release.v1.other.v1, namespace: apps, labels: {owner: helm, name: other}}", wantIn: true},
		// Flux.
		{in: "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: web, labels: {kustomize.toolkit.fluxcd.io/name: apps, kustomize.toolkit.fluxcd.io/namespace: flux-system}}"},
		{in: "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: web, labels: {kustomize.toolkit.fluxcd.io/name: apps, kustomize.toolkit.fluxcd.io/namespace: flux-system}}", gitops: true, wantIn: true},
		{in: "apiVersion: v1\nkind: Namespace\nmetadata: {name: web, labels: {kustomize.toolkit.fluxcd.io/name: apps}}", wantIn: true},
		{in: "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata: {name: w.example.com, labels: {kustomize.toolkit.fluxcd.io/name: apps}}", wantIn: true},
		{in: "apiVersion: v1\nkind: Secret\ntype: helm.sh/release.v1\nmetadata: {name: sh.helm.release.v1.web-podinfo.v1, namespace: flux-system, labels: {owner: helm, name: web-podinfo}}"},
		{in: "apiVersion: v1\nkind: Secret\ntype: helm.sh/release.v1\nmetadata: {name: sh.helm.release.v1.web-podinfo.v1, namespace: flux-system, labels: {owner: helm, name: web-podinfo}}", gitops: true, wantIn: true},
		{in: "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: d, namespace: web, annotations: {argocd.argoproj.io/tracking-id: \"shop:apps/Deployment:web/d\"}}"},
		// State and what other resources need stay, also from Helm or GitOps.
		{in: "apiVersion: v1\nkind: Secret\nmetadata: {name: pg-password, namespace: web, labels: {helm.toolkit.fluxcd.io/name: podinfo, helm.toolkit.fluxcd.io/namespace: flux-system}, annotations: {meta.helm.sh/release-name: web-podinfo, meta.helm.sh/release-namespace: web}}", wantIn: true},
		{in: "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: data, namespace: web, annotations: {meta.helm.sh/release-name: web-podinfo, meta.helm.sh/release-namespace: web}}", wantIn: true},
		{in: "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata: {name: c.example.com, annotations: {meta.helm.sh/release-name: web-podinfo, meta.helm.sh/release-namespace: web}}", wantIn: true},
		{in: "apiVersion: v1\nkind: Namespace\nmetadata: {name: web, annotations: {meta.helm.sh/release-name: web-podinfo, meta.helm.sh/release-namespace: web}}", wantIn: true},
		// A sealed release record.
		{in: "apiVersion: bitnami.com/v1alpha1\nkind: SealedSecret\nmetadata: {name: sh.helm.release.v1.web-podinfo.v1, namespace: flux-system}\nspec: {template: {type: helm.sh/release.v1, metadata: {labels: {owner: helm, name: web-podinfo}}}}"},
		// The release name from status.history (shortened by Flux).
		{in: "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: d, namespace: web, annotations: {meta.helm.sh/release-name: shortened-abc123, meta.helm.sh/release-namespace: web}}"},
	}

	for _, tt := range tests {
		o := &ownership{includeDistro: tt.distro, includeGitOps: tt.gitops}
		for _, d := range dump {
			o.add(mustDecode(t, d))
		}

		reason := o.managedReason(mustDecode(t, tt.in))
		if (reason == "") != tt.wantIn {
			t.Errorf("%s (distro %v, gitops %v): reason %q, want restored %v", strings.ReplaceAll(tt.in, "\n", " "), tt.distro, tt.gitops, reason, tt.wantIn)
		}
	}
}

func TestOwnedReason(t *testing.T) {
	t.Parallel()

	o := &ownership{comesBack: map[string]bool{"back": true}}

	tests := []struct {
		in       string
		leaveOut bool
	}{
		{"apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: Cluster, name: pg, uid: back, controller: true}]}", true},
		// The owner does not come back (left out, or not selected).
		{"apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: Cluster, name: pg, uid: gone, controller: true}]}", false},
		// Not the controller.
		{"apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: Cluster, name: pg, uid: back}]}", false},
		// State, and custom resources (Machines, Crossplane managed resources).
		{"apiVersion: v1\nkind: Secret\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: Cluster, name: pg, uid: back, controller: true}]}", false},
		{"apiVersion: cluster.x-k8s.io/v1beta1\nkind: Machine\nmetadata: {name: m, namespace: db, ownerReferences: [{kind: MachineSet, name: ms, uid: back, controller: true}]}", false},
	}

	for _, tt := range tests {
		if got := o.ownedReason(mustDecode(t, tt.in)) != ""; got != tt.leaveOut {
			t.Errorf("%s: left out %v, want %v", strings.ReplaceAll(tt.in, "\n", " "), got, tt.leaveOut)
		}
	}
}

func TestDifferingFields(t *testing.T) {
	t.Parallel()

	dumped := mustDecode(t, "apiVersion: v1\nkind: Secret\nmetadata: {name: s, namespace: n}\nstringData: {a: b}")
	// The live object: base64 data, server-set fields, an int from JSON.
	live := mustDecode(t, "apiVersion: v1\nkind: Secret\nmetadata: {name: s, namespace: n, uid: x, resourceVersion: \"1\", managedFields: [{manager: m}]}\ndata: {a: Yg==}")

	paths, err := differingFields(&normalize.Options{SecretsAsStringData: true}, dumped, live)
	if err != nil || len(paths) != 0 {
		t.Fatalf("same Secret: %v %v", paths, err)
	}

	live["data"] = map[string]any{"a": "Yw==", "x": "eA=="}

	paths, err = differingFields(&normalize.Options{SecretsAsStringData: true}, dumped, live)
	if err != nil || strings.Join(paths, ",") != "stringData.a,stringData.x" {
		t.Fatalf("changed Secret: %v %v", paths, err)
	}
}
