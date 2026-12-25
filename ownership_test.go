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
		"apiVersion: postgresql.cnpg.io/v1\nkind: ScheduledBackup\nmetadata: {name: daily, namespace: db, uid: owner-uid}",
		"apiVersion: helm.cattle.io/v1\nkind: HelmChart\nmetadata: {name: traefik, namespace: kube-system, annotations: {objectset.rio.cattle.io/owner-gvk: \"k3s.cattle.io/v1, Kind=Addon\"}}",
		"apiVersion: helm.cattle.io/v1\nkind: HelmChart\nmetadata: {name: mine, namespace: kube-system}\nspec: {targetNamespace: apps}",
		"apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\nmetadata: {name: podinfo, namespace: flux-system}\nspec: {targetNamespace: web}",
	}

	tests := []struct {
		in                     string
		distro, gitops, wantIn bool
	}{
		// Owner in the dump: left out, unless it holds state.
		{in: "apiVersion: postgresql.cnpg.io/v1\nkind: Backup\nmetadata: {name: b, namespace: db, ownerReferences: [{kind: ScheduledBackup, name: daily, uid: owner-uid, controller: true}]}"},
		{in: "apiVersion: v1\nkind: Secret\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: ScheduledBackup, name: daily, uid: owner-uid, controller: true}]}", wantIn: true},
		{in: "apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: X, name: x, uid: other-uid, controller: true}]}", wantIn: true},
		{in: "apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: db, ownerReferences: [{kind: ScheduledBackup, name: daily, uid: owner-uid}]}", wantIn: true},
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
