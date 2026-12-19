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
