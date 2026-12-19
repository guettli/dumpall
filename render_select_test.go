package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeDumpFiles(t *testing.T, files map[string]string) string {
	t.Helper()

	dir := t.TempDir()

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

	return dir
}

func TestParseNamespaceMapping(t *testing.T) {
	t.Parallel()

	m, err := parseNamespaceMapping([]string{"shop:shop-restore", " db:db2 "})
	if err != nil {
		t.Fatal(err)
	}

	if m["shop"] != "shop-restore" || m["db"] != "db2" || len(m) != 2 {
		t.Fatalf("got %v", m)
	}

	for _, bad := range [][]string{
		{"shop"},
		{":x"},
		{"x:"},
		{"a:Bad_Name"},
		{"a:x", "a:y"}, // one source, two targets
		{"a:x", "b:x"}, // two sources, one target
	} {
		_, err := parseNamespaceMapping(bad)
		if err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestMapNamespaces(t *testing.T) {
	t.Parallel()

	mapping := map[string]string{"shop": "shop2"}

	for _, tc := range []struct {
		name, in string
		want     []string
		notWant  []string
	}{
		{
			name: "namespaced resource",
			in:   "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: shop}",
			want: []string{"namespace: shop2"},
		},
		{
			name: "other namespace unchanged",
			in:   "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: db}",
			want: []string{"namespace: db"},
		},
		{
			name:    "Namespace object",
			in:      "apiVersion: v1\nkind: Namespace\nmetadata: {name: shop, labels: {kubernetes.io/metadata.name: shop, team: a}}",
			want:    []string{"name: shop2", "kubernetes.io/metadata.name: shop2", "team: a"},
			notWant: []string{"name: shop\n"},
		},
		{
			name: "ClusterRoleBinding subjects",
			in:   "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRoleBinding\nmetadata: {name: b}\nsubjects: [{kind: ServiceAccount, name: op, namespace: shop}, {kind: ServiceAccount, name: x, namespace: db}]",
			want: []string{"namespace: shop2", "namespace: db"},
		},
		{
			name: "PersistentVolume claimRef",
			in:   "apiVersion: v1\nkind: PersistentVolume\nmetadata: {name: pv}\nspec: {claimRef: {name: data, namespace: shop}}",
			want: []string{"namespace: shop2"},
		},
		{
			name: "webhook service",
			in:   "apiVersion: admissionregistration.k8s.io/v1\nkind: ValidatingWebhookConfiguration\nmetadata: {name: h}\nwebhooks: [{name: a.b.c, clientConfig: {service: {name: wh, namespace: shop}}}]",
			want: []string{"namespace: shop2"},
		},
		{
			name: "APIService",
			in:   "apiVersion: apiregistration.k8s.io/v1\nkind: APIService\nmetadata: {name: v1.x.io}\nspec: {service: {name: s, namespace: shop}}",
			want: []string{"namespace: shop2"},
		},
		{
			name: "CRD conversion webhook",
			in:   "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata: {name: ws.x.io}\nspec: {conversion: {strategy: Webhook, webhook: {clientConfig: {service: {name: s, namespace: shop}}}}}",
			want: []string{"namespace: shop2"},
		},
	} {
		obj := mustDecode(t, tc.in)
		mapNamespaces(obj, mapping)

		b, err := encodeYAML(obj)
		if err != nil {
			t.Fatal(err)
		}

		for _, w := range tc.want {
			if !strings.Contains(string(b), w) {
				t.Errorf("%s: missing %q in\n%s", tc.name, w, b)
			}
		}

		for _, nw := range tc.notWant {
			if strings.Contains(string(b), nw) {
				t.Errorf("%s: unexpected %q in\n%s", tc.name, nw, b)
			}
		}
	}
}

func TestRunRender_NamespacesAndMapping(t *testing.T) {
	t.Parallel()

	dir := writeDumpFiles(t, map[string]string{
		"_cluster/Namespace/shop.yaml":                               "apiVersion: v1\nkind: Namespace\nmetadata: {name: shop}\n",
		"_cluster/Namespace/db.yaml":                                 "apiVersion: v1\nkind: Namespace\nmetadata: {name: db}\n",
		"_cluster/rbac.authorization.k8s.io_ClusterRole/reader.yaml": "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: reader}\n",
		"shop/ConfigMap/cfg.yaml":                                    "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: shop}\n",
		"db/ConfigMap/cfg.yaml":                                      "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: db}\n",
	})

	var out, summary bytes.Buffer

	err := runRender(renderOpts{out: &out, summaryOut: &summary, namespacesCSV: "shop", namespaceMapping: []string{"shop:shop2"}}, dir)
	if err != nil {
		t.Fatal(err)
	}

	got := out.String()
	for _, want := range []string{"name: shop2\n", "namespace: shop2\n"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}

	for _, notWant := range []string{"db", "reader", "namespace: shop\n"} {
		if strings.Contains(got, notWant) {
			t.Errorf("unexpected %q in\n%s", notWant, got)
		}
	}

	if !strings.Contains(summary.String(), "Rendered 2 resources.") {
		t.Errorf("summary: %s", summary.String())
	}

	// _cluster selects the cluster-scoped resources.
	out.Reset()

	err = runRender(renderOpts{out: &out, summaryOut: &summary, namespacesCSV: "shop,_cluster"}, dir)
	if err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(out.String(), "name: reader") || strings.Contains(out.String(), "namespace: db") {
		t.Errorf("-n shop,_cluster:\n%s", out.String())
	}

	// shop:db collides with the namespace db of the dump.
	err = runRender(renderOpts{out: &out, summaryOut: &summary, namespaceMapping: []string{"shop:db"}}, dir)
	if err == nil || !strings.Contains(err.Error(), "are both") {
		t.Errorf("want a collision error, got %v", err)
	}
}

func TestRunRender_SelectsBeforeDecrypting(t *testing.T) {
	t.Parallel()

	// Looks SOPS-encrypted, decrypting it fails (no key, broken data).
	encrypted := "apiVersion: v1\nkind: Secret\nmetadata: {name: s, namespace: db}\nstringData:\n  a: ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]\n" +
		"sops:\n  mac: ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]\n  version: 3.9.0\n"
	dir := writeDumpFiles(t, map[string]string{
		"shop/ConfigMap/cfg.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: shop}\n",
		"db/Secret/s.yaml":        encrypted,
	})

	var out, summary bytes.Buffer

	err := runRender(renderOpts{out: &out, summaryOut: &summary}, dir)
	if err == nil {
		t.Fatal("test setup: the broken SOPS file decrypted")
	}

	err = runRender(renderOpts{out: &out, summaryOut: &summary, namespacesCSV: "shop"}, dir)
	if err != nil {
		t.Fatalf("-n shop decrypted a Secret of db: %v", err)
	}
}

func TestRunRender_NamespaceObjectsWithCluster(t *testing.T) {
	t.Parallel()

	dir := writeDumpFiles(t, map[string]string{
		"_cluster/Namespace/shop.yaml":                               "apiVersion: v1\nkind: Namespace\nmetadata: {name: shop}\n",
		"_cluster/Namespace/db.yaml":                                 "apiVersion: v1\nkind: Namespace\nmetadata: {name: db}\n",
		"_cluster/rbac.authorization.k8s.io_ClusterRole/reader.yaml": "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: reader}\n",
	})

	for csv, want := range map[string][]string{
		"shop,_cluster": {"name: shop\n", "name: reader\n"},
		"_cluster":      {"name: shop\n", "name: db\n", "name: reader\n"},
	} {
		var out, summary bytes.Buffer

		err := runRender(renderOpts{out: &out, summaryOut: &summary, namespacesCSV: csv}, dir)
		if err != nil {
			t.Fatal(err)
		}

		for _, w := range want {
			if !strings.Contains(out.String(), w) {
				t.Errorf("-n %s: missing %q in\n%s", csv, w, out.String())
			}
		}

		if csv == "shop,_cluster" && strings.Contains(out.String(), "name: db\n") {
			t.Errorf("-n shop,_cluster rendered the Namespace db:\n%s", out.String())
		}
	}
}

func TestRunRender_SealedSecretMapping(t *testing.T) {
	t.Parallel()

	sealed := "apiVersion: bitnami.com/v1alpha1\nkind: SealedSecret\nmetadata: {name: s, namespace: shop}\nspec: {encryptedData: {a: AgB=}}\n"
	dir := writeDumpFiles(t, map[string]string{"shop/bitnami.com_SealedSecret/s.yaml": sealed})

	var out, summary bytes.Buffer

	err := runRender(renderOpts{out: &out, summaryOut: &summary, namespaceMapping: []string{"shop:shop2"}}, dir)
	if err == nil || !strings.Contains(err.Error(), "--sealed-secrets-key") {
		t.Fatalf("want an error that points to --sealed-secrets-key, got %v", err)
	}

	clusterWide := strings.Replace(sealed, "metadata: {", "metadata: {annotations: {sealedsecrets.bitnami.com/cluster-wide: \"true\"}, ", 1)
	dir = writeDumpFiles(t, map[string]string{"shop/bitnami.com_SealedSecret/s.yaml": clusterWide})

	err = runRender(renderOpts{out: &out, summaryOut: &summary, namespaceMapping: []string{"shop:shop2"}}, dir)
	if err != nil {
		t.Fatalf("a cluster-wide SealedSecret can move: %v", err)
	}
}

func TestRunRender_Warnings(t *testing.T) {
	t.Parallel()

	dir := writeDumpFiles(t, map[string]string{
		"shop/ConfigMap/cfg.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: shop}\n",
		"_cluster/rbac.authorization.k8s.io_ClusterRoleBinding/b.yaml": "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRoleBinding\nmetadata: {name: b}\n" +
			"roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: view}\nsubjects: [{kind: ServiceAccount, name: op, namespace: shop}]\n",
	})

	var out, summary bytes.Buffer

	err := runRender(renderOpts{out: &out, summaryOut: &summary, namespacesCSV: "shpo,shop,_cluster", namespaceMapping: []string{"shop:shop2", "nope:x"}}, dir)
	if err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{
		`--namespaces: "shpo" matches no namespace of the dump`,
		`--namespace-mapping: the dump has no namespace "nope"`,
		"changes the original b (it is cluster-scoped)",
	} {
		if !strings.Contains(summary.String(), want) {
			t.Errorf("missing warning %q in:\n%s", want, summary.String())
		}
	}

	// A collision within the selection.
	dir = writeDumpFiles(t, map[string]string{
		"shop/ConfigMap/cfg.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: shop}\n",
		"db/ConfigMap/cfg.yaml":   "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: db}\n",
	})

	err = runRender(renderOpts{out: &out, summaryOut: &summary, namespacesCSV: "shop", namespaceMapping: []string{"shop:db"}}, dir)
	if err != nil {
		t.Fatalf("-n shop: db is not rendered, no collision: %v", err)
	}
}

func TestMapNamespaces_Selectors(t *testing.T) {
	t.Parallel()

	obj := mustDecode(t, `apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: np, namespace: shop}
spec:
  ingress:
  - from:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: shop}}
    - namespaceSelector: {matchExpressions: [{key: kubernetes.io/metadata.name, operator: In, values: [shop, db]}]}
`)

	if !mapNamespaces(obj, map[string]string{"shop": "shop2"}) {
		t.Fatal("want changed")
	}

	b, err := encodeYAML(obj)
	if err != nil {
		t.Fatal(err)
	}

	if strings.Count(string(b), "shop2") != 3 || !strings.Contains(string(b), "- db") {
		t.Fatalf("selectors not mapped:\n%s", b)
	}
}
