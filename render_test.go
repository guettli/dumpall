package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func mustDecode(t *testing.T, s string) map[string]any {
	t.Helper()

	obj, err := decodeK8sYAML([]byte(s))
	if err != nil {
		t.Fatal(err)
	}

	return obj
}

func TestCleanForRestore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, in      string
		want, notWant []string
	}{
		{
			name: "metadata and status",
			in: `apiVersion: v1
kind: ConfigMap
metadata:
  name: c
  namespace: n
  uid: 1
  resourceVersion: "2"
  creationTimestamp: "2026-01-01T00:00:00Z"
  ownerReferences: [{apiVersion: v1, kind: X, name: x, uid: 3}]
  labels: {keep: me}
status: {a: b}
data: {k: v}`,
			want:    []string{"keep: me", "k: v"},
			notWant: []string{"uid", "resourceVersion", "creationTimestamp", "ownerReferences", "status"},
		},
		{
			name:    "Service clusterIP",
			in:      "apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: n}\nspec: {clusterIP: 10.0.0.5, clusterIPs: [10.0.0.5], ports: [{port: 80}]}",
			want:    []string{"port: 80"},
			notWant: []string{"clusterIP"},
		},
		{
			name: "headless Service keeps None",
			in:   "apiVersion: v1\nkind: Service\nmetadata: {name: s, namespace: n}\nspec: {clusterIP: None}",
			want: []string{"clusterIP: None"},
		},
		{
			name:    "service account token",
			in:      "apiVersion: v1\nkind: Secret\nmetadata: {name: t, namespace: n, annotations: {kubernetes.io/service-account.name: ci, kubernetes.io/service-account.uid: old}}\ntype: kubernetes.io/service-account-token\ndata: {token: abc}",
			want:    []string{"kubernetes.io/service-account.name: ci"},
			notWant: []string{"token: abc", "service-account.uid"},
		},
		{
			name:    "PVC selected node",
			in:      "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: c, namespace: n, annotations: {volume.kubernetes.io/selected-node: old-node, keep: me}}",
			want:    []string{"keep: me"},
			notWant: []string{"selected-node"},
		},
		{
			name: "Job selector",
			in: `apiVersion: batch/v1
kind: Job
metadata: {name: j, namespace: n}
spec:
  selector: {matchLabels: {batch.kubernetes.io/controller-uid: u}}
  template:
    metadata:
      labels: {batch.kubernetes.io/controller-uid: u, controller-uid: u, job-name: j, app: x}`,
			want:    []string{"app: x"},
			notWant: []string{"selector", "controller-uid", "job-name"},
		},
		{
			name:    "PV claimRef",
			in:      "apiVersion: v1\nkind: PersistentVolume\nmetadata: {name: pv}\nspec: {claimRef: {name: c, namespace: n, uid: u, resourceVersion: \"1\"}}",
			want:    []string{"name: c"},
			notWant: []string{"uid", "resourceVersion"},
		},
		{
			name:    "aggregated ClusterRole",
			in:      "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: agg}\naggregationRule: {clusterRoleSelectors: [{matchLabels: {a: b}}]}\nrules: [{verbs: [get]}]",
			want:    []string{"aggregationRule"},
			notWant: []string{"rules"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj := mustDecode(t, tt.in)
			cleanForRestore(obj)

			b, err := encodeYAML(obj)
			if err != nil {
				t.Fatal(err)
			}

			for _, w := range tt.want {
				if !strings.Contains(string(b), w) {
					t.Errorf("lacks %q:\n%s", w, b)
				}
			}

			for _, nw := range tt.notWant {
				if strings.Contains(string(b), nw) {
					t.Errorf("contains %q:\n%s", nw, b)
				}
			}
		})
	}
}

func TestLeaveOutReason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   string
		want bool
	}{
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: n}", false},
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: kube-root-ca.crt, namespace: n}", true},
		// Owned: only derived kinds are left out, state (Secrets, ...) is kept.
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: n, ownerReferences: [{kind: X, name: x, uid: u, controller: true}]}", false},
		{"apiVersion: v1\nkind: Secret\nmetadata: {name: cluster-ca, namespace: n, ownerReferences: [{kind: KubeadmControlPlane, name: x, uid: u, controller: true}]}", false},
		{"apiVersion: v1\nkind: Pod\nmetadata: {name: p, namespace: n, ownerReferences: [{kind: ReplicaSet, name: x, uid: u, controller: true}]}", true},
		{"apiVersion: v1\nkind: Pod\nmetadata: {name: p, namespace: n}\nstatus: {phase: Running}", false},
		{"apiVersion: v1\nkind: Pod\nmetadata: {name: p, namespace: n}\nstatus: {phase: Succeeded}", true},
		{"apiVersion: apps/v1\nkind: ReplicaSet\nmetadata: {name: r, namespace: n, ownerReferences: [{kind: Deployment, name: x, uid: u, controller: true}]}", true},
		{"apiVersion: batch/v1\nkind: Job\nmetadata: {name: j, namespace: n, ownerReferences: [{kind: CronJob, name: x, uid: u, controller: true}]}", true},
		{"apiVersion: batch/v1\nkind: Job\nmetadata: {name: j, namespace: n}\nstatus: {conditions: [{type: Complete, status: \"True\"}]}", true},
		{"apiVersion: batch/v1\nkind: Job\nmetadata: {name: j, namespace: n}\nstatus: {active: 1}", false},
		{"apiVersion: coordination.k8s.io/v1\nkind: Lease\nmetadata: {name: node1, namespace: kube-node-lease}", true},
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: kubeadm-config, namespace: kube-system}", true},
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: my-config, namespace: kube-system}", false},
		{"apiVersion: v1\nkind: Secret\nmetadata: {name: bootstrap-token-abc, namespace: kube-system}\ntype: bootstrap.kubernetes.io/token", true},
		{"apiVersion: v1\nkind: Secret\nmetadata: {name: node1.node-password.k3s, namespace: kube-system}", true},
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: kube-system, labels: {addonmanager.kubernetes.io/mode: Reconcile}}", true},
		{"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: n, ownerReferences: [{kind: X, name: x, uid: u}]}", false},
		{"apiVersion: v1\nkind: Node\nmetadata: {name: n1}", true},
		{"apiVersion: metrics.k8s.io/v1beta1\nkind: PodMetrics\nmetadata: {name: p, namespace: n}", true},
		{"apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: admin, labels: {kubernetes.io/bootstrapping: rbac-defaults}}", true},
		{"apiVersion: v1\nkind: Service\nmetadata: {name: kubernetes, namespace: default}", true},
		{"apiVersion: v1\nkind: Service\nmetadata: {name: kubernetes, namespace: other}", false},
		{"apiVersion: apiregistration.k8s.io/v1\nkind: APIService\nmetadata: {name: v1.apps, labels: {kube-aggregator.kubernetes.io/automanaged: onstart}}", true},
		{"apiVersion: apiregistration.k8s.io/v1\nkind: APIService\nmetadata: {name: v1beta1.metrics.k8s.io}", false},
		{"apiVersion: networking.k8s.io/v1\nkind: IPAddress\nmetadata: {name: 10.43.0.10}", true},
		{"apiVersion: networking.k8s.io/v1\nkind: ServiceCIDR\nmetadata: {name: kubernetes}", true},
		{"apiVersion: networking.k8s.io/v1\nkind: ServiceCIDR\nmetadata: {name: extra}", false},
		{"apiVersion: k3s.cattle.io/v1\nkind: ETCDSnapshotFile\nmetadata: {name: s}", true},
	}
	for _, tt := range tests {
		got := leaveOutReason(mustDecode(t, tt.in)) != ""
		if got != tt.want {
			t.Errorf("%s: left out %v, want %v", strings.ReplaceAll(tt.in, "\n", " "), got, tt.want)
		}
	}
}

func TestRunRenderOrder(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	files := map[string]string{
		"_cluster/apiextensions.k8s.io_CustomResourceDefinition/widgets.example.com.yaml": "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata: {name: widgets.example.com}\n",
		"_cluster/Namespace/app.yaml": "apiVersion: v1\nkind: Namespace\nmetadata: {name: app}\n",
		"_cluster/admissionregistration.k8s.io_ValidatingWebhookConfiguration/hook.yaml": "apiVersion: admissionregistration.k8s.io/v1\nkind: ValidatingWebhookConfiguration\nmetadata: {name: hook}\n",
		"_cluster/rbac.authorization.k8s.io_ClusterRole/reader.yaml":                     "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: reader}\n",
		"app/apps_Deployment/web.yaml":                                                   "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: web, namespace: app}\n",
		"app/ConfigMap/cfg.yaml":                                                         "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: app}\n",
		"app/Service/web.yaml":                                                           "apiVersion: v1\nkind: Service\nmetadata: {name: web, namespace: app}\n",
		"app/example.com_Widget/w.yaml":                                                  "apiVersion: example.com/v1\nkind: Widget\nmetadata: {name: w, namespace: app}\n",
	}

	for rel, content := range files {
		p := filepath.Join(dir, rel)

		err := os.MkdirAll(filepath.Dir(p), 0o700)
		if err != nil {
			t.Fatal(err)
		}

		err = os.WriteFile(p, []byte(content), 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}

	err := writeDumpMeta(dir, dumpMeta{Backup: true})
	if err != nil {
		t.Fatal(err)
	}

	var out, summary bytes.Buffer

	err = runRender(renderOpts{out: &out, summaryOut: &summary}, dir)
	if err != nil {
		t.Fatal(err)
	}

	var kinds []string

	for line := range strings.SplitSeq(out.String(), "\n") {
		if kind, ok := strings.CutPrefix(line, "kind: "); ok {
			kinds = append(kinds, kind)
		}
	}

	want := "CustomResourceDefinition Namespace ClusterRole ConfigMap Service Deployment Widget ValidatingWebhookConfiguration"
	if strings.Join(kinds, " ") != want {
		t.Errorf("order:\n got %s\nwant %s", strings.Join(kinds, " "), want)
	}

	if strings.Contains(summary.String(), "Warning") {
		t.Errorf("unexpected warning for a --backup dump: %s", summary.String())
	}

	out.Reset()

	err = runRender(renderOpts{out: &out, summaryOut: &summary, crdsOnly: true, skipCRDs: true}, dir)
	if err == nil {
		t.Error("--crds-only with --skip-crds accepted")
	}
}

func TestRestoreWarning(t *testing.T) {
	t.Parallel()

	pv := mustDecode(t, "apiVersion: v1\nkind: PersistentVolume\nmetadata: {name: pv}\nspec: {persistentVolumeReclaimPolicy: Delete, nodeAffinity: {required: {}}}")

	w := restoreWarning(pv)
	if !strings.Contains(w, "reclaimPolicy Delete") || !strings.Contains(w, "nodeAffinity") {
		t.Errorf("got %q", w)
	}

	retain := mustDecode(t, "apiVersion: v1\nkind: PersistentVolume\nmetadata: {name: pv}\nspec: {persistentVolumeReclaimPolicy: Retain}")
	if w := restoreWarning(retain); w != "" {
		t.Errorf("Retain: got %q", w)
	}
}
