package main

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guettli/kubenorm/normalize"
	"github.com/spf13/cobra"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	testAPIVersion       = "apiVersion"
	testKindField        = "kind"
	testNameField        = "name"
	testAnnotField       = "annotations"
	testLabelsField      = "labels"
	testSpecField        = "spec"
	testStatusField      = "status"
	testUIDField         = "uid"
	testControllerField  = "controller"
	rbacV1GroupVersion   = "rbac.authorization.k8s.io/v1"
	testAggRuleField     = "aggregationRule"
	testCRSelectorsField = "clusterRoleSelectors"
	testKindDeployment   = "Deployment"
	testFooPattern       = "foo-*"
	testNameDemo         = "demo"
	testLabelKeep        = "keep"
	testLabelRemove      = "remove"
	testProgressDLS      = "progressDeadlineSeconds"
	testAnnotRevision    = "deployment.kubernetes.io/revision"
	testAnnotClusterctl  = "clusterctl.cluster.x-k8s.io"
)

func TestWriteYAML_RedactsSecretDataAndRemovesLastAppliedAnnotation(t *testing.T) {
	t.Parallel()

	fixtureValue := "fixture-redaction-target-1"
	obj := secretObject(fixtureValue)

	outFile := filepath.Join(t.TempDir(), "secret.yaml")
	opts := &options{quiet: true}

	err := writeYAML(outFile, obj, opts)
	if err != nil {
		t.Fatalf("writeYAML returned error: %v", err)
	}

	contentBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}

	content := string(contentBytes)

	if !strings.Contains(content, "password: "+redactionMarkerValue) {
		t.Fatalf("expected output to contain redacted password, got:\n%s", content)
	}

	if strings.Contains(content, fixtureValue) {
		t.Fatalf("output leaked secret value %q:\n%s", fixtureValue, content)
	}

	if strings.Contains(content, "kubectl.kubernetes.io/last-applied-configuration") {
		t.Fatalf("output leaked annotation key %q:\n%s", "kubectl.kubernetes.io/last-applied-configuration", content)
	}
}

func TestWriteYAML_DumpSecretsKeepsSecretValues(t *testing.T) {
	t.Parallel()

	fixtureValue := "fixture-redaction-target-2"
	obj := secretObject(fixtureValue)

	outFile := filepath.Join(t.TempDir(), "secret.yaml")
	opts := &options{
		quiet:       true,
		dumpSecrets: true,
	}

	err := writeYAML(outFile, obj, opts)
	if err != nil {
		t.Fatalf("writeYAML returned error: %v", err)
	}

	contentBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}

	content := string(contentBytes)

	if !strings.Contains(content, "password: "+fixtureValue) {
		t.Fatalf("expected output to contain original password, got:\n%s", content)
	}

	if strings.Contains(content, redactionMarkerValue) {
		t.Fatalf("expected output to not contain redaction marker %q, got:\n%s", redactionMarkerValue, content)
	}
}

func TestWriteYAML_SecretsAsStringData(t *testing.T) {
	t.Parallel()

	plainValue := "my-plain-password"
	encodedValue := base64.StdEncoding.EncodeToString([]byte(plainValue))

	obj := map[string]any{
		testAPIVersion: "v1",
		testKindField:  "Secret",
		fieldMetadata: map[string]any{
			testNameField: "my-secret",
			"namespace":   "default",
		},
		"data": map[string]any{
			"password": encodedValue,
		},
	}

	outFile := filepath.Join(t.TempDir(), "secret.yaml")
	opts := &options{
		quiet:               true,
		dumpSecrets:         true,
		secretsAsStringData: true,
	}

	err := writeYAML(outFile, obj, opts)
	if err != nil {
		t.Fatalf("writeYAML returned error: %v", err)
	}

	contentBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}

	content := string(contentBytes)

	if !strings.Contains(content, "stringData:") {
		t.Fatalf("expected output to contain stringData, got:\n%s", content)
	}

	if !strings.Contains(content, "password: "+plainValue) {
		t.Fatalf("expected output to contain decoded password %q, got:\n%s", plainValue, content)
	}

	if strings.Contains(content, "\ndata:\n") {
		t.Fatalf("expected output to not contain top-level 'data:' field, got:\n%s", content)
	}

	if strings.Contains(content, encodedValue) {
		t.Fatalf("expected output to not contain base64-encoded value %q, got:\n%s", encodedValue, content)
	}
}

func TestRootCmd_SecretsAsStringDataRequiresDumpSecrets(t *testing.T) {
	t.Parallel()

	cmd := buildRootCmd()
	cmd.SetArgs([]string{"--secrets-as-stringdata"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected error when --secrets-as-stringdata is set without --dump-secrets")
	}

	if !strings.Contains(err.Error(), "--dump-secrets") {
		t.Fatalf("expected error to mention --dump-secrets, got: %v", err)
	}
}

func TestRootCmd_SecretsAsStringDataIsDefault(t *testing.T) {
	t.Parallel()

	flag := buildRootCmd().Flags().Lookup("secrets-as-stringdata")
	if flag == nil || flag.DefValue != "true" {
		t.Fatalf("--secrets-as-stringdata must default to true, got %+v", flag)
	}
}

// TestRootCmd_KubeconfigFlagsPerCommand: --kubeconfig and --context must be
// stored per command tree. With a package-level variable the commands which
// tests build in parallel share one address (data race) and overwrite each
// other's values.
func TestRootCmd_KubeconfigFlagsPerCommand(t *testing.T) {
	t.Parallel()

	cmds := make([]*cobra.Command, 2)

	var wg sync.WaitGroup

	for i := range cmds {
		wg.Go(func() {
			cmds[i] = buildRootCmd()
		})
	}

	wg.Wait()

	for _, name := range []string{"kubeconfig", "context"} {
		err := cmds[0].PersistentFlags().Set(name, "value-of-first-command")
		if err != nil {
			t.Fatal(err)
		}

		got := cmds[1].PersistentFlags().Lookup(name).Value.String()
		if got != "" {
			t.Errorf("--%s leaked into the second command: %q", name, got)
		}
	}
}

// TestRestConfig_UsesKubeconfigOptions: the flags must reach the client
// config, so a bogus --kubeconfig fails instead of being ignored.
func TestRestConfig_UsesKubeconfigOptions(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "does-not-exist")

	_, err := restConfig(&kubeconfigOptions{path: path}, false)
	if err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("want an error mentioning %q, got: %v", path, err)
	}
}

func TestNormOptions_SecretsAsStringDataOnlyWithDumpSecrets(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		dumpSecrets, asStringData, want bool
	}{
		{dumpSecrets: true, asStringData: true, want: true},
		{dumpSecrets: true, asStringData: false, want: false},
		{dumpSecrets: false, asStringData: true, want: false},
	} {
		opts := &options{dumpSecrets: tc.dumpSecrets, secretsAsStringData: tc.asStringData}

		got := opts.normOptions()
		if got.SecretsAsStringData != tc.want {
			t.Errorf("%+v: SecretsAsStringData = %v, want %v", tc, got.SecretsAsStringData, tc.want)
		}

		if got.RedactSecrets && got.SecretsAsStringData {
			t.Errorf("%+v: RedactSecrets and SecretsAsStringData are mutually exclusive", tc)
		}
	}
}

func TestWriteYAML_PrunesEmptyAnnotationsAfterRedaction(t *testing.T) {
	t.Parallel()

	fixtureValue := "fixture-redaction-target-3"
	obj := secretObject(fixtureValue)

	metadataMap, ok := obj[fieldMetadata].(map[string]any)
	if !ok {
		t.Fatal("expected metadata to be map[string]any")
	}

	annotations, ok := metadataMap[testAnnotField].(map[string]any)
	if !ok {
		t.Fatal("expected annotations to be map[string]any")
	}

	delete(annotations, "other")

	outFile := filepath.Join(t.TempDir(), "secret.yaml")
	opts := &options{quiet: true}

	err := writeYAML(outFile, obj, opts)
	if err != nil {
		t.Fatalf("writeYAML returned error: %v", err)
	}

	contentBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}

	content := string(contentBytes)

	if strings.Contains(content, "annotations:") {
		t.Fatalf("expected empty annotations map to be pruned, got:\n%s", content)
	}
}

func TestWriteYAML_PreservesCRDStatusSubresources(t *testing.T) {
	t.Parallel()

	obj := map[string]any{
		testAPIVersion: "apiextensions.k8s.io/v1",
		testKindField:  "CustomResourceDefinition",
		fieldMetadata: map[string]any{
			testNameField: "extensionconfigs.runtime.cluster.x-k8s.io",
		},
		testSpecField: map[string]any{
			"group": "runtime.cluster.x-k8s.io",
			"names": map[string]any{
				testKindField: "ExtensionConfig",
				"plural":      "extensionconfigs",
				"singular":    "extensionconfig",
			},
			"scope": "Cluster",
			"versions": []any{
				map[string]any{
					testNameField: "v1alpha1",
					"served":      true,
					"storage":     false,
					"schema": map[string]any{
						"openAPIV3Schema": map[string]any{
							"type": "object",
						},
					},
					"subresources": map[string]any{
						testStatusField: map[string]any{},
					},
				},
				map[string]any{
					testNameField: "v1beta2",
					"served":      true,
					"storage":     true,
					"schema": map[string]any{
						"openAPIV3Schema": map[string]any{
							"type": "object",
						},
					},
					"subresources": map[string]any{
						testStatusField: map[string]any{},
					},
				},
			},
		},
	}

	outFile := filepath.Join(t.TempDir(), "crd.yaml")
	opts := &options{quiet: true}

	err := writeYAML(outFile, obj, opts)
	if err != nil {
		t.Fatalf("writeYAML returned error: %v", err)
	}

	contentBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}

	content := string(contentBytes)
	if got := strings.Count(content, "status: {}"); got != 2 {
		t.Fatalf("expected both CRD versions to keep subresources.status, got %d occurrences:\n%s", got, content)
	}
}

func secretObject(fixtureValue string) map[string]any {
	return map[string]any{
		testAPIVersion: "v1",
		testKindField:  "Secret",
		fieldMetadata: map[string]any{
			testNameField: "my-secret",
			"namespace":   "default",
			testAnnotField: map[string]any{
				"kubectl.kubernetes.io/last-applied-configuration": `{testAPIVersion:"v1",testKindField:"Secret","data":{"password":"` + fixtureValue + `"}}`,
				"objectset.rio.cattle.io/applied":                  "copy:" + fixtureValue,
				"kapp.k14s.io/original":                            "copy:" + fixtureValue,
				"other":                                            "keep-me",
			},
		},
		"data": map[string]any{
			"password": fixtureValue,
		},
	}
}

func TestReadYamlFromDir_SkipsDocumentsWithoutMetadata(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()

	err := os.WriteFile(filepath.Join(inputDir, "kustomization.yaml"), []byte(`
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - deployment.yaml
`), 0o600)
	if err != nil {
		t.Fatalf("write kustomization file: %v", err)
	}

	err = os.WriteFile(filepath.Join(inputDir, "configmap.yaml"), []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: cfg
  namespace: default
data:
  key: value
`), 0o600)
	if err != nil {
		t.Fatalf("write configmap file: %v", err)
	}

	outputDir := filepath.Join(t.TempDir(), "out")
	opts := &options{
		outputDir: outputDir,
		quiet:     true,
	}

	err = readYAMLFrom(inputDir, opts)
	if err != nil {
		t.Fatalf("readYAMLFrom returned error: %v", err)
	}

	_, err = os.Stat(filepath.Join(outputDir, "default", "ConfigMap", "cfg.yaml"))
	if err != nil {
		t.Fatalf("expected configmap output file: %v", err)
	}

	kustomizeOut := filepath.Join(outputDir, clusterNamespace, "Kustomization")

	_, err = os.Stat(kustomizeOut)
	if err == nil {
		t.Fatalf("expected kustomization to be skipped, but found output at %s", kustomizeOut)
	}
}

func TestShouldProcessItem(t *testing.T) {
	t.Parallel()

	opts := &options{
		namespaceFilter: []string{"alpha"},
	}

	tests := []struct {
		name         string
		item         *unstructured.Unstructured
		isNamespaced bool
		want         bool
	}{
		{
			name:         "namespaced resource in filter",
			item:         newObject("ConfigMap", "cfg", "alpha"),
			isNamespaced: true,
			want:         true,
		},
		{
			name:         "namespaced resource not in filter",
			item:         newObject("ConfigMap", "cfg", "beta"),
			isNamespaced: true,
			want:         false,
		},
		{
			name:         "namespace object in filter",
			item:         newObject("Namespace", "alpha", ""),
			isNamespaced: false,
			want:         true,
		},
		{
			name:         "other cluster scoped resource skipped",
			item:         newObject("Node", "node-1", ""),
			isNamespaced: false,
			want:         false,
		},
	}

	for i := range tests {
		tc := tests[i]

		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := shouldProcessItem(tc.item, tc.isNamespaced, opts)
			if got != tc.want {
				t.Fatalf("shouldProcessItem() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestShouldProcessItem_SkipOwned(t *testing.T) {
	t.Parallel()

	controllerTrue := true
	controllerFalse := false

	tests := []struct {
		name      string
		owners    []any
		skipOwned bool
		want      bool
	}{
		{
			name:      "no owner references, skipOwned on",
			owners:    nil,
			skipOwned: true,
			want:      true,
		},
		{
			name: "non-controlling owner reference, skipOwned on",
			owners: []any{
				map[string]any{
					testAPIVersion:      "v1",
					testKindField:       "Namespace",
					testNameField:       "default",
					testUIDField:        "uid-ns",
					testControllerField: controllerFalse,
				},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "owner reference without controller field, skipOwned on",
			owners: []any{
				map[string]any{
					testAPIVersion: "v1",
					testKindField:  "Namespace",
					testNameField:  "default",
					testUIDField:   "uid-ns",
				},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "controlling owner reference, skipOwned on",
			owners: []any{
				map[string]any{
					testAPIVersion:      "apps/v1",
					testKindField:       "ReplicaSet",
					testNameField:       "my-rs",
					testUIDField:        "uid-rs",
					testControllerField: controllerTrue,
				},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "controlling owner reference, skipOwned off",
			owners: []any{
				map[string]any{
					testAPIVersion:      "apps/v1",
					testKindField:       "ReplicaSet",
					testNameField:       "my-rs",
					testUIDField:        "uid-rs",
					testControllerField: controllerTrue,
				},
			},
			skipOwned: false,
			want:      true,
		},
	}

	for i := range tests {
		tc := tests[i]

		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			item := newObject("Pod", "p", "default")
			if tc.owners != nil {
				metadataAny, ok := item.Object[fieldMetadata].(map[string]any)
				if !ok {
					t.Fatal("expected metadata to be map[string]any")
				}

				metadataAny["ownerReferences"] = tc.owners
			}

			opts := &options{skipOwned: tc.skipOwned}

			got := shouldProcessItem(item, true, opts)
			if got != tc.want {
				t.Fatalf("shouldProcessItem() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestShouldProcessItem_SkipOwnedAutogenerated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		obj       map[string]any
		skipOwned bool
		want      bool
	}{
		{
			name: "aggregated ClusterRole, skipOwned on",
			obj: map[string]any{
				testAPIVersion: rbacV1GroupVersion,
				testKindField:  "ClusterRole",
				fieldMetadata:  map[string]any{testNameField: "admin"},
				testAggRuleField: map[string]any{
					testCRSelectorsField: []any{
						map[string]any{
							"matchLabels": map[string]any{
								"rbac.authorization.k8s.io/aggregate-to-admin": "true",
							},
						},
					},
				},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "aggregated ClusterRole, skipOwned off",
			obj: map[string]any{
				testAPIVersion: rbacV1GroupVersion,
				testKindField:  "ClusterRole",
				fieldMetadata:  map[string]any{testNameField: "admin"},
				testAggRuleField: map[string]any{
					testCRSelectorsField: []any{},
				},
			},
			skipOwned: false,
			want:      true,
		},
		{
			name: "plain ClusterRole without aggregationRule, skipOwned on",
			obj: map[string]any{
				testAPIVersion: rbacV1GroupVersion,
				testKindField:  "ClusterRole",
				fieldMetadata:  map[string]any{testNameField: "view"},
				"rules":        []any{},
			},
			skipOwned: true,
			want:      true,
		},
		{
			name: "ClusterRole with empty aggregationRule map, skipOwned on",
			obj: map[string]any{
				testAPIVersion:   rbacV1GroupVersion,
				testKindField:    "ClusterRole",
				fieldMetadata:    map[string]any{testNameField: "view"},
				testAggRuleField: map[string]any{},
			},
			skipOwned: true,
			want:      true,
		},
		{
			name: "non-ClusterRole with aggregationRule field, skipOwned on",
			obj: map[string]any{
				testAPIVersion:   "v1",
				testKindField:    "ConfigMap",
				fieldMetadata:    map[string]any{testNameField: "cfg", "namespace": "default"},
				testAggRuleField: map[string]any{testCRSelectorsField: []any{}},
			},
			skipOwned: true,
			want:      true,
		},
		{
			name: "RBAC bootstrap ClusterRole, skipOwned on",
			obj: map[string]any{
				testAPIVersion: rbacV1GroupVersion,
				testKindField:  "ClusterRole",
				fieldMetadata: map[string]any{
					testNameField: "system:basic-user",
					testLabelsField: map[string]any{
						"kubernetes.io/bootstrapping": "rbac-defaults",
					},
				},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "RBAC bootstrap RoleBinding, skipOwned on",
			obj: map[string]any{
				testAPIVersion: rbacV1GroupVersion,
				testKindField:  "RoleBinding",
				fieldMetadata: map[string]any{
					testNameField: "system:controller:bootstrap-signer",
					"namespace":   "kube-public",
					testLabelsField: map[string]any{
						"kubernetes.io/bootstrapping": "rbac-defaults",
					},
				},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "ConfigMap with bootstrap label is not RBAC, skipOwned on",
			obj: map[string]any{
				testAPIVersion: "v1",
				testKindField:  "ConfigMap",
				fieldMetadata: map[string]any{
					testNameField: "cfg",
					"namespace":   "default",
					testLabelsField: map[string]any{
						"kubernetes.io/bootstrapping": "rbac-defaults",
					},
				},
			},
			skipOwned: true,
			want:      true,
		},
		{
			name: "default ServiceAccount, skipOwned on",
			obj: map[string]any{
				testAPIVersion: "v1",
				testKindField:  "ServiceAccount",
				fieldMetadata:  map[string]any{testNameField: "default", "namespace": "default"},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "non-default ServiceAccount, skipOwned on",
			obj: map[string]any{
				testAPIVersion: "v1",
				testKindField:  "ServiceAccount",
				fieldMetadata:  map[string]any{testNameField: "my-sa", "namespace": "default"},
			},
			skipOwned: true,
			want:      true,
		},
		{
			name: "kube-root-ca.crt ConfigMap, skipOwned on",
			obj: map[string]any{
				testAPIVersion: "v1",
				testKindField:  "ConfigMap",
				fieldMetadata:  map[string]any{testNameField: "kube-root-ca.crt", "namespace": "default"},
			},
			skipOwned: true,
			want:      false,
		},
		{
			name: "kube-root-ca.crt ConfigMap, skipOwned off",
			obj: map[string]any{
				testAPIVersion: "v1",
				testKindField:  "ConfigMap",
				fieldMetadata:  map[string]any{testNameField: "kube-root-ca.crt", "namespace": "default"},
			},
			skipOwned: false,
			want:      true,
		},
		{
			name: "non-core ConfigMap-named kube-root-ca.crt, skipOwned on",
			obj: map[string]any{
				testAPIVersion: "example.com/v1",
				testKindField:  "ConfigMap",
				fieldMetadata:  map[string]any{testNameField: "kube-root-ca.crt", "namespace": "default"},
			},
			skipOwned: true,
			want:      true,
		},
	}

	for i := range tests {
		tc := tests[i]

		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			item := &unstructured.Unstructured{Object: tc.obj}
			opts := &options{skipOwned: tc.skipOwned}

			isNamespaced := false
			if _, ok := tc.obj[fieldMetadata].(map[string]any)["namespace"]; ok {
				isNamespaced = true
			}

			got := shouldProcessItem(item, isNamespaced, opts)
			if got != tc.want {
				t.Fatalf("shouldProcessItem() = %v, want %v", got, tc.want)
			}
		})
	}
}

func newObject(kind string, name string, namespace string) *unstructured.Unstructured {
	metadata := map[string]any{
		testNameField: name,
	}

	obj := map[string]any{
		testAPIVersion: "v1",
		testKindField:  kind,
		fieldMetadata:  metadata,
	}

	if namespace != "" {
		metadata["namespace"] = namespace
	}

	return &unstructured.Unstructured{Object: obj}
}

func TestValidateKindFilterMatchesResources(t *testing.T) {
	t.Parallel()

	resourceList := []*meta.APIResourceList{
		{
			GroupVersion: "v1",
			APIResources: []meta.APIResource{
				{Kind: "ConfigMap"},
				{Kind: "Secret"},
			},
		},
		{
			GroupVersion: "apps/v1",
			APIResources: []meta.APIResource{
				{Kind: testKindDeployment},
			},
		},
	}

	tests := []struct {
		name       string
		kindFilter []string
		wantErr    bool
	}{
		{name: "empty filter passes", kindFilter: nil, wantErr: false},
		{name: "exact match passes", kindFilter: []string{"ConfigMap"}, wantErr: false},
		{name: "glob match passes", kindFilter: []string{"Config*"}, wantErr: false},
		{name: "multiple kinds one matches", kindFilter: []string{testKindDeployment, "DoesNotExist"}, wantErr: false},
		{name: "no match returns error", kindFilter: []string{"asdf"}, wantErr: true},
		{name: "all no match returns error", kindFilter: []string{"Foo", "Bar"}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := validateKindFilterMatchesResources(tc.kindFilter, resourceList)
			if tc.wantErr && err == nil {
				t.Fatal("expected error, got nil")
			}

			if !tc.wantErr && err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
		})
	}
}

func TestRunDiff_WithExistingTempDirs(t *testing.T) {
	t.Parallel()

	// Create temporary directories representing the two sides of the diff.
	dirA := t.TempDir()
	dirB := t.TempDir()

	// Create some sample YAML files in both directories.
	manifestA := filepath.Join(dirA, "configmap.yaml")
	manifestB := filepath.Join(dirB, "configmap.yaml")

	contentA := `apiVersion: v1
kind: ConfigMap
metadata:
  name: test-config
data:
  key: valueA
`
	contentB := `apiVersion: v1
kind: ConfigMap
metadata:
  name: test-config
data:
  key: valueB
`

	err := os.WriteFile(manifestA, []byte(contentA), 0o600)
	if err != nil {
		t.Fatalf("failed to write manifest A: %v", err)
	}

	err = os.WriteFile(manifestB, []byte(contentB), 0o600)
	if err != nil {
		t.Fatalf("failed to write manifest B: %v", err)
	}

	// runDiff should not fail with "output directory already exists" error.
	// Since the values for data.key differ, it should return errDiffsFound.
	err = runDiff([]string{"--read-yaml-from", dirA, dirB})
	if err == nil {
		t.Fatal("expected differences found error, got nil")
	}

	if !errors.Is(err, errDiffsFound) {
		t.Fatalf("expected errDiffsFound, got: %v", err)
	}
}

func TestRunDiff_SecretDataEqualsStringData(t *testing.T) {
	writeSecret := func(dir, fields string) {
		t.Helper()

		content := "apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: default\n" + fields

		err := os.WriteFile(filepath.Join(dir, "secret.yaml"), []byte(content), 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}

	// As the api-server returns it, and as dumpall writes it by default.
	dirData := t.TempDir()
	writeSecret(dirData, "data:\n  password: czNjcmV0\n  bin: /+4A\n")

	dirStringData := t.TempDir()
	writeSecret(dirStringData, "stringData:\n  password: s3cret\ndata:\n  bin: /+4A\n")

	err := runDiff([]string{"--read-yaml-from", dirData, dirStringData, "--dump-secrets"})
	if err != nil {
		t.Fatalf("data and stringData with the same values must not differ: %v", err)
	}

	dirChanged := t.TempDir()
	writeSecret(dirChanged, "stringData:\n  password: changed\ndata:\n  bin: /+4A\n")

	err = runDiff([]string{"--read-yaml-from", dirData, dirChanged, "--dump-secrets"})
	if !errors.Is(err, errDiffsFound) {
		t.Fatalf("expected errDiffsFound for a changed value, got: %v", err)
	}
}

func TestRunDiff_QuietDefault(t *testing.T) {
	// Create temporary directories representing the two sides of the diff.
	dirA := t.TempDir()
	dirB := t.TempDir()

	manifestA := filepath.Join(dirA, "configmap.yaml")
	manifestB := filepath.Join(dirB, "configmap.yaml")

	content := `apiVersion: v1
kind: ConfigMap
metadata:
  name: test-config
data:
  key: value
`

	err := os.WriteFile(manifestA, []byte(content), 0o600)
	if err != nil {
		t.Fatalf("failed to write manifest A: %v", err)
	}

	err = os.WriteFile(manifestB, []byte(content), 0o600)
	if err != nil {
		t.Fatalf("failed to write manifest B: %v", err)
	}

	// Capture stdout.
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w

	// Run with quiet default (should NOT print progress outputs like "Written:")
	err = runDiff([]string{"--read-yaml-from", dirA, dirB})

	w.Close()

	var buf bytes.Buffer

	_, _ = io.Copy(&buf, r)
	os.Stdout = oldStdout

	if err != nil {
		t.Fatalf("expected no differences/errors, got: %v", err)
	}

	output := buf.String()
	if strings.Contains(output, "Written:") || strings.Contains(output, "Total files written:") {
		t.Errorf("expected quiet output by default, but got progress logs: %q", output)
	}

	// Run with --quiet=false (should print progress outputs like "Written:")
	r2, w2, _ := os.Pipe()
	os.Stdout = w2

	err = runDiff([]string{"--read-yaml-from", dirA, dirB, "--quiet=false"})

	w2.Close()

	var buf2 bytes.Buffer

	_, _ = io.Copy(&buf2, r2)
	os.Stdout = oldStdout

	if err != nil {
		t.Fatalf("expected no differences/errors, got: %v", err)
	}

	output2 := buf2.String()
	if !strings.Contains(output2, "Written:") || !strings.Contains(output2, "Total files written:") {
		t.Errorf("expected progress logs with --quiet=false, but got output: %q", output2)
	}
}

// The normalization engine is tested in github.com/guettli/kubenorm. The
// tests below check that dumpall's flags reach it.

func finalizedOpts(t *testing.T, opts *options) *options {
	t.Helper()

	err := finalizeOpts(opts)
	if err != nil {
		t.Fatalf("finalizeOpts: %v", err)
	}

	return opts
}

func TestWriteYAML_FlagsReachKubenorm(t *testing.T) {
	t.Parallel()

	newDeployment := func() map[string]any {
		return map[string]any{
			testAPIVersion: appsV1,
			testKindField:  testKindDeployment,
			"metadata": map[string]any{
				testNameField:   testNameDemo,
				"namespace":     "default",
				testUIDField:    "abc",
				"managedFields": []any{map[string]any{"manager": "kubectl"}},
			},
			testSpecField:   map[string]any{testProgressDLS: 600, "replicas": 1},
			testStatusField: map[string]any{"replicas": 1},
		}
	}

	for _, tc := range []struct {
		name        string
		opts        *options
		contains    []string
		notContains []string
	}{
		{
			name:        "no ignore config",
			opts:        &options{},
			contains:    []string{"uid: abc", "status:", testProgressDLS},
			notContains: []string{"managedFields"},
		},
		{
			name:        "common ignore config",
			opts:        &options{ignoreConfigUseCommon: true},
			contains:    []string{"replicas: 1"},
			notContains: []string{"uid:", "status:", testProgressDLS, "managedFields"},
		},
		{
			name:     "dump managed fields wins over common config",
			opts:     &options{ignoreConfigUseCommon: true, dumpManagedFields: true},
			contains: []string{"managedFields", "manager: kubectl"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			outFile := filepath.Join(t.TempDir(), "out.yaml")

			err := writeYAML(outFile, newDeployment(), finalizedOpts(t, tc.opts))
			if err != nil {
				t.Fatal(err)
			}

			data, err := os.ReadFile(outFile)
			if err != nil {
				t.Fatal(err)
			}

			content := string(data)
			if !strings.HasPrefix(content, "# https://github.com/guettli/dumpall version: ") {
				t.Fatalf("missing dumpall header:\n%s", content)
			}

			for _, want := range tc.contains {
				if !strings.Contains(content, want) {
					t.Errorf("missing %q in:\n%s", want, content)
				}
			}

			for _, unwanted := range tc.notContains {
				if strings.Contains(content, unwanted) {
					t.Errorf("unexpected %q in:\n%s", unwanted, content)
				}
			}
		})
	}
}

func TestShouldProcessItem_FilterFlags(t *testing.T) {
	t.Parallel()

	opts := finalizedOpts(t, &options{
		namespacesCSV:        "alpha,foo-1",
		nameRegex:            "^keep-",
		skipNameGlob:         "keep-skipped",
		excludeNamespacesCSV: testFooPattern,
	})

	for _, tc := range []struct {
		item         *unstructured.Unstructured
		isNamespaced bool
		want         bool
	}{
		{newObject("ConfigMap", "keep-a", "alpha"), true, true},
		{newObject("ConfigMap", "drop-a", "alpha"), true, false},
		{newObject("ConfigMap", "keep-a", "beta"), true, false},
		{newObject("ConfigMap", "keep-skipped", "alpha"), true, false},
		{newObject("ConfigMap", "keep-a", "foo-1"), true, false},
		{newObject("Namespace", "keep-ns", ""), false, false},
	} {
		got := shouldProcessItem(tc.item, tc.isNamespaced, opts)
		if got != tc.want {
			t.Errorf("%s %s/%s: got %v, want %v", tc.item.GetKind(), tc.item.GetNamespace(), tc.item.GetName(), got, tc.want)
		}
	}
}

func TestReadYamlFromDir_AppliesIgnoreConfigFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	inputDir := filepath.Join(dir, "input")
	configFile := filepath.Join(dir, "ignore.yaml")

	err := os.MkdirAll(filepath.Join(inputDir, "nested"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(filepath.Join(inputDir, "nested", "cm.yml"), []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n  namespace: alpha\ndata:\n  key: value\nstatus:\n  phase: Active\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(configFile, []byte("removeFields:\n  - fields:\n      - status\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(dir, "out")

	err = readYAMLFrom(inputDir, finalizedOpts(t, &options{outputDir: outputDir, quiet: true, ignoreConfigFile: configFile}))
	if err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(filepath.Join(outputDir, "alpha", "ConfigMap", "cfg.yaml"))
	if err != nil {
		t.Fatal(err)
	}

	if strings.Contains(string(data), "status:") || !strings.Contains(string(data), "key: value") {
		t.Fatalf("unexpected output:\n%s", data)
	}
}

// Not parallel: replaces deprecationOut.
func TestCheckNormalized_WarnsDeprecated(t *testing.T) {
	var out bytes.Buffer

	deprecationOut = &out

	t.Cleanup(func() { deprecationOut = os.Stderr })

	cmd := buildCheckNormalizedCmd()
	cmd.SetArgs([]string{"scripts/testdata/files"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	_ = cmd.Execute()

	want := "Warning: check-normalized is deprecated and will be removed. Use kubenorm norm --check (https://github.com/guettli/kubenorm).\n"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}

func TestCheckRemovable(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	err := os.MkdirAll(filepath.Join(dir, "ns", "ConfigMap"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(filepath.Join(dir, "ns", "ConfigMap", "a.yaml"), []byte("kind: ConfigMap\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = checkRemovable(dir)
	if err != nil {
		t.Fatalf("dump dir: %v", err)
	}

	err = checkRemovable(filepath.Join(dir, "missing"))
	if err != nil {
		t.Fatalf("missing dir: %v", err)
	}

	err = os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("keep me\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = checkRemovable(dir)
	if err == nil || !strings.Contains(err.Error(), "refusing to remove") {
		t.Fatalf("expected refusal, got %v", err)
	}
}

func TestListable(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		verbs []string
		want  bool
	}{
		{verbs: []string{"create"}, want: false},
		{verbs: []string{"get", "create"}, want: false},
		{verbs: []string{"get", "list", "watch"}, want: true},
		{verbs: nil, want: true},
	} {
		got := listable(meta.APIResource{Name: "x", Verbs: tc.verbs})
		if got != tc.want {
			t.Errorf("listable(%v) = %v, want %v", tc.verbs, got, tc.want)
		}
	}
}

func TestNamespacePatternMatches(t *testing.T) {
	t.Parallel()

	existing := map[string]struct{}{"demo": {}, "team-a": {}}

	for pattern, want := range map[string]bool{
		"demo":     true,
		"team-*":   true,
		"_cluster": true,
		"_*":       true,
		"other":    false,
		"prod-*":   false,
	} {
		if got := namespacePatternMatches(pattern, existing); got != want {
			t.Errorf("%q: got %v, want %v", pattern, got, want)
		}
	}
}

func TestReadYAMLFrom_UnmatchedNamespaces(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "out")

	err := os.WriteFile(filepath.Join(inputDir, "cm.yaml"), []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: demo\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	opts := finalizedOpts(t, &options{outputDir: outputDir, quiet: true, namespacesCSV: "demo,typo,_cluster"})
	opts.deferNamespaceWarning = true

	err = readYAMLFrom(inputDir, opts)
	if err != nil {
		t.Fatal(err)
	}

	if want := []string{"typo", "_cluster"}; !slices.Equal(opts.unmatchedNamespaces, want) {
		t.Fatalf("got %v, want %v", opts.unmatchedNamespaces, want)
	}
}

func TestReadYAMLFrom_CountsSkips(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "out")

	input := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: demo\n---\n" +
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: other\n---\n" +
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: demo\n---\n" +
		"apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  namespace: demo\n"

	err := os.WriteFile(filepath.Join(inputDir, "all.yaml"), []byte(input), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	skips := normalize.NewSkipCounts("old", "new")
	opts := finalizedOpts(t, &options{
		outputDir: outputDir, quiet: true, namespacesCSV: "demo",
		ignoreConfigUseCommon: true, skipSecrets: true,
	})
	opts.skips, opts.skipColumn = skips, 1

	err = readYAMLFrom(inputDir, opts)
	if err != nil {
		t.Fatal(err)
	}

	rows := skips.Rows()
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %v", rows)
	}

	for i, want := range []struct{ reason, kind string }{
		{"--namespaces: namespace not selected", "ConfigMap"},
		{skipReasonNoSecrets, "Secret"},
		{"skipResources[pods] in common config", "Pod"},
	} {
		if row := rows[i]; row.Reason != want.reason || row.Kind != want.kind || !slices.Equal(row.Counts, []int{0, 1}) {
			t.Errorf("row %d: got %v, want %s %s [0 1]", i, row, want.reason, want.kind)
		}
	}
}

func TestReadYAMLFrom_MarksUnlistedOnClusterSide(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()

	input := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: demo\n---\n" +
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: tmp-1\n---\n" +
		"apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: d\n  namespace: demo\n---\n" +
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: demo\n---\n" +
		"apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  namespace: demo\n---\n" +
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: other\n"

	err := os.WriteFile(filepath.Join(inputDir, "all.yaml"), []byte(input), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	newOpts := func(dir string) *options {
		return finalizedOpts(t, &options{
			outputDir: filepath.Join(t.TempDir(), dir), quiet: true,
			ignoreConfigUseCommon: true, kindFilterCSV: "ConfigMap,Pod,Secret",
			excludeNamespacesCSV: "tmp-*", namespacesCSV: "demo,tmp-*",
		})
	}

	skips := normalize.NewSkipCounts("old", "new")
	cluster := newOpts("cluster")
	cluster.skips, cluster.skipColumn = skips, 1

	dump := newOpts("dump")
	dump.skips, dump.skipColumn = skips, 0
	dump.skipSecrets = true
	dump.clusterSide = cluster

	err = readYAMLFrom(inputDir, dump)
	if err != nil {
		t.Fatal(err)
	}

	got := map[string][]bool{}
	for _, row := range skips.Rows() {
		got[row.Reason+" "+row.Kind] = row.Uncounted
	}

	// The api-server side never lists the Deployment (--kind), the
	// ConfigMap in tmp-1 (--exclude-namespaces), Secrets (no
	// --dump-secrets) and Pods (a skip rule of the whole kind). It lists
	// the ConfigMap in other and drops it for --namespaces: counted.
	want := map[string]bool{
		"--kind: kind does not match Deployment.apps":    true,
		"excludeNamespaces tmp-* ConfigMap":              true,
		skipReasonNoSecrets + " Secret":                  true,
		"skipResources[pods] in common config Pod":       true,
		"--namespaces: namespace not selected ConfigMap": false,
	}

	for key, uncounted := range got {
		wantNew, ok := want[key]
		if !ok || uncounted[0] || uncounted[1] != wantNew {
			t.Errorf("%s: uncounted %v, want [false %v] (known: %v)", key, uncounted, wantNew, ok)
		}
	}

	if len(got) != len(want) {
		t.Fatalf("expected %d rows, got %v", len(want), got)
	}
}

func TestReadYAMLFrom_UnlistedRowsKeepRealCounts(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()

	owned := "apiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nmetadata:\n  name: %s\n  namespace: %s\n" +
		"  ownerReferences:\n  - apiVersion: v1\n    kind: ConfigMap\n    name: o\n    uid: u\nroleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: r}\n"
	input := fmt.Sprintf(owned, "a", "tmp-1") + "---\n" + fmt.Sprintf(owned, "b", "demo") + "---\n" +
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: tmp-1\n---\n" +
		"apiVersion: apps/v1\nkind: ReplicaSet\nmetadata:\n  name: rs\n  namespace: demo\n" +
		"  ownerReferences:\n  - apiVersion: apps/v1\n    kind: Deployment\n    name: d\n    uid: u\n---\n" +
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: sealed\n  namespace: demo\n"

	err := os.WriteFile(filepath.Join(inputDir, "all.yaml"), []byte(input), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	newOpts := func(dir string) *options {
		return finalizedOpts(t, &options{
			outputDir: filepath.Join(t.TempDir(), dir), quiet: true,
			ignoreConfigUseCommon: true, skipOwned: true, excludeNamespacesCSV: "tmp-*",
			kindFilterCSV: "RoleBinding,ConfigMap,ReplicaSet,Secret",
		})
	}

	skips := normalize.NewSkipCounts("old", "new")
	cluster := newOpts("cluster")
	cluster.skips, cluster.skipColumn = skips, 1
	// As set by a dump: ReplicaSets are in toSkip; ConfigMaps were listed
	// without the fieldSelector.
	cluster.listedKinds = &kindSet{}
	cluster.listedKinds.add(schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "RoleBinding"})
	cluster.listedKinds.add(schema.GroupKind{Kind: "ConfigMap"})
	cluster.unfilteredKinds.add(schema.GroupKind{Kind: "ConfigMap"})

	dump := newOpts("dump")
	dump.skips, dump.skipColumn = skips, 0
	dump.skipSecrets = true
	dump.skipSealedSecretOwned = true
	dump.sealedSecretNames = map[string]struct{}{"demo/sealed": {}}
	dump.clusterSide = cluster

	err = readYAMLFrom(inputDir, dump)
	if err != nil {
		t.Fatal(err)
	}

	got := map[string]bool{}
	for _, row := range skips.Rows() {
		got[row.Reason+" "+row.Kind] = row.Uncounted[1]
	}

	want := map[string]bool{
		// Owned in an excluded namespace: --skip-owned comes first, the
		// cluster counts this row in the other namespaces.
		"--skip-owned: has ownerReference RoleBinding.rbac.authorization.k8s.io": false,
		// Listed without fieldSelector: counted client-side.
		"excludeNamespaces tmp-* ConfigMap": false,
		// toSkip: never listed.
		"--skip-owned: has ownerReference ReplicaSet.apps": true,
		// No Secrets without --dump-secrets.
		skipReasonSealedSecret + " Secret": true,
	}
	if !maps.Equal(got, want) {
		t.Fatalf("uncounted on the cluster side:\ngot  %v\nwant %v", got, want)
	}
}

func TestReadYAMLFrom_GeneratedEndpointsUncounted(t *testing.T) {
	t.Parallel()

	slice := "apiVersion: discovery.k8s.io/v1\nkind: EndpointSlice\naddressType: IPv4\nmetadata:\n  name: %s\n  namespace: %s\n  labels: {%s}\n"
	endpoints := "apiVersion: v1\nkind: Endpoints\nmetadata:\n  name: %s\n  namespace: %s\n  labels: {%s}\n"
	leader := "apiVersion: v1\nkind: Endpoints\nmetadata:\n  name: lock\n  namespace: demo\n  annotations: {control-plane.alpha.kubernetes.io/leader: x}\n"

	for _, tc := range []struct {
		name, doc string
		generated bool
	}{
		{"slice-controller", fmt.Sprintf(slice, "a", "demo", "endpointslice.kubernetes.io/managed-by: endpointslice-controller.k8s.io"), true},
		{"slice-mirroring", fmt.Sprintf(slice, "a", "demo", "endpointslice.kubernetes.io/managed-by: endpointslicemirroring-controller.k8s.io"), true},
		{"slice-kubernetes", fmt.Sprintf(slice, "kubernetes", "default", ""), true},
		{"slice-other-controller", fmt.Sprintf(slice, "a", "demo", "endpointslice.kubernetes.io/managed-by: cilium"), false},
		{"endpoints-controller", fmt.Sprintf(endpoints, "a", "demo", "endpoints.kubernetes.io/managed-by: endpoint-controller"), true},
		{"endpoints-kubernetes", fmt.Sprintf(endpoints, "kubernetes", "default", ""), true},
		{"endpoints-leader-lock", leader, true},
		{"endpoints-hand-written", fmt.Sprintf(endpoints, "db", "demo", "app: db"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inputDir := t.TempDir()

			err := os.WriteFile(filepath.Join(inputDir, "doc.yaml"), []byte(tc.doc), 0o600)
			if err != nil {
				t.Fatal(err)
			}

			newOpts := func(dir string) *options {
				return finalizedOpts(t, &options{outputDir: filepath.Join(t.TempDir(), dir), quiet: true})
			}

			skips := normalize.NewSkipCounts("old", "new")
			cluster := newOpts("cluster")
			cluster.skips, cluster.skipColumn = skips, 1

			dump := newOpts("dump")
			dump.skips, dump.skipColumn = skips, 0
			dump.clusterSide = cluster

			err = readYAMLFrom(inputDir, dump)
			if err != nil {
				t.Fatal(err)
			}

			rows := skips.Rows()
			if !tc.generated {
				if len(rows) != 0 {
					t.Fatalf("expected the resource kept, got %+v", rows)
				}

				return
			}

			if len(rows) != 1 || rows[0].Reason != skipReasonGenerated || rows[0].Counts[0] != 1 || !rows[0].Uncounted[1] {
				t.Fatalf("expected one %q row, uncounted on the cluster side, got %+v", skipReasonGenerated, rows)
			}
		})
	}
}

func TestRunDiffCore_SkipSummarySides(t *testing.T) {
	t.Parallel()

	newDir := t.TempDir()
	oldDir := t.TempDir()
	pod := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: %s\n  namespace: demo\n"

	err := os.WriteFile(filepath.Join(newDir, "pods.yaml"), []byte(fmt.Sprintf(pod, "a")+"---\n"+fmt.Sprintf(pod, "b")), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(filepath.Join(oldDir, "pod.yaml"), []byte(fmt.Sprintf(pod, "c")), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	var summary bytes.Buffer

	err = runDiffCore(diffOpts{readYamlFrom: newDir, quiet: true, summaryOut: &summary}, oldDir)
	if err != nil {
		t.Fatalf("expected no differences, got %v", err)
	}

	// The local dump is old, --read-yaml-from (or the cluster) new.
	want := "Skipped resources  old  new\n" +
		"  skipResources[pods] in common config\n" +
		"    Pod              1    2\n"
	if got := summary.String(); got != want {
		t.Fatalf("expected 1 Pod skipped on the old side and 2 on the new one, got:\n%s", got)
	}

	summary.Reset()

	err = runDiffCore(diffOpts{readYamlFrom: newDir, quiet: true, summaryOut: &summary, noSkipSummary: true}, oldDir)
	if err != nil || summary.Len() != 0 {
		t.Fatalf("expected no summary with --no-skip-summary, got %v:\n%s", err, summary.String())
	}
}

func TestCheckNoPlaintextCredentials(t *testing.T) {
	t.Parallel()

	deployment := func(name, value string) map[string]any {
		return map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]any{"name": "web", "namespace": "demo"},
			"spec": map[string]any{"template": map[string]any{"spec": map[string]any{"containers": []any{
				map[string]any{"name": "app", "env": []any{map[string]any{"name": name, "value": value}}},
			}}}},
		}
	}

	err := checkNoPlaintextCredentials(deployment("DB_PASSWORD", "fixture-not-a-real-password"))
	if err == nil || !strings.Contains(err.Error(), "spec.template.spec.containers[0].env[0].value") ||
		!errors.Is(err, errPlaintextCredentials) || strings.Contains(err.Error(), "fixture-not-a-real-password") {
		t.Fatalf("expected an error naming the field, not the value, got %v", err)
	}

	tiller := map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "app.v1", "namespace": "kube-system", "labels": map[string]any{"OWNER": "TILLER", "NAME": "app"}},
		"data":     map[string]any{"release": "H4sIfixture"},
	}

	err = checkNoPlaintextCredentials(tiller)
	if err == nil || !strings.Contains(err.Error(), "data.release") {
		t.Fatalf("expected the Helm release to be reported, got %v", err)
	}

	obj := deployment("LOG_LEVEL", "debug")

	err = checkNoPlaintextCredentials(obj)
	if err != nil {
		t.Fatalf("unexpected error %v", err)
	}

	// The object itself is not changed.
	withCredential := deployment("DB_PASSWORD", "fixture-kept")

	err = checkNoPlaintextCredentials(withCredential)
	if err == nil {
		t.Fatal("expected an error")
	}

	if got := fmt.Sprint(withCredential["spec"]); !strings.Contains(got, "fixture-kept") {
		t.Fatalf("object changed: %s", got)
	}
}

func TestLabelSelectorsParse(t *testing.T) {
	t.Parallel()

	for resource, selector := range labelSelectors {
		_, err := labels.Parse(selector)
		if err != nil {
			t.Errorf("%s: %v", resource, err)
		}
	}
}

func TestConsumeProcessingEvents_AllCredentialErrors(t *testing.T) {
	t.Parallel()

	events := make(chan processingEvent, 3)
	for _, event := range []processingEvent{
		{err: fmt.Errorf("out/b.yaml: %w: data.release", errPlaintextCredentials)},
		{err: fmt.Errorf("out/a.yaml: %w: env[0].value", errPlaintextCredentials)},
		{writtenFile: "out/c.yaml"},
	} {
		events <- event
	}

	close(events)

	count, err := consumeProcessingEvents(events, &options{quiet: true})
	if count != 1 || err == nil {
		t.Fatalf("got %d, %v", count, err)
	}

	msg := err.Error()
	if !strings.HasPrefix(msg, "2 resources hold credentials") || !strings.Contains(msg, "removeFields") ||
		strings.Index(msg, "out/a.yaml") > strings.Index(msg, "out/b.yaml") {
		t.Fatalf("expected both files, sorted, and the way out:\n%s", msg)
	}

	events = make(chan processingEvent, 1)
	events <- processingEvent{err: fmt.Errorf("out/a.yaml: %w: env[0].value", errPlaintextCredentials)}

	close(events)

	_, err = consumeProcessingEvents(events, &options{quiet: true, backup: true})
	if err == nil || strings.Contains(err.Error(), "--ignore-config") {
		t.Fatalf("--backup refuses --ignore-config, got %v", err)
	}
}

func TestWriteYAML_PlaintextCredentialsWithSOPS(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cm := func() map[string]any {
		return map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "c", "namespace": "demo"},
			"data":     map[string]any{"url": "postgres://app:fixture-pw@db/app"}, //nolint:gosec // test fixture, not a credential
		}
	}

	// With SOPS: an error, no file.
	withSOPS := &options{outputDir: dir, quiet: true, dumpSecrets: true, sopsRecipients: []string{"age1fixture"}}
	path := filepath.Join(dir, "c.yaml")

	err := writeYAML(path, cm(), withSOPS)
	if !errors.Is(err, errPlaintextCredentials) || !strings.Contains(err.Error(), path) {
		t.Fatalf("expected the credential error, got %v", err)
	}

	_, statErr := os.Stat(path)
	if !os.IsNotExist(statErr) {
		t.Fatalf("file written: %v", statErr)
	}

	// Without encryption (-s alone) dumpall writes it, as before.
	err = writeYAML(path, cm(), &options{outputDir: dir, quiet: true, dumpSecrets: true})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLabelSkip(t *testing.T) {
	t.Parallel()

	opts := finalizedOpts(t, &options{selector: "tier=web"})
	noSelector := finalizedOpts(t, &options{})

	item := func(l map[string]string) *unstructured.Unstructured {
		u := &unstructured.Unstructured{}
		u.SetLabels(l)

		return u
	}

	for _, tc := range []struct {
		name   string
		labels map[string]string
		opts   *options
		want   string
	}{
		{"match", map[string]string{"tier": "web"}, opts, ""},
		{"no match", map[string]string{"tier": "db"}, opts, skipReasonSelector},
		{"no labels", nil, opts, skipReasonSelector},
		{"excluded although matching", map[string]string{"tier": "web", excludeLabel: "true"}, opts, skipReasonExcludeLabel},
		{"excluded without selector", map[string]string{excludeLabel: "true"}, noSelector, skipReasonExcludeLabel},
		{"exclude label not true", map[string]string{excludeLabel: "false"}, noSelector, ""},
	} {
		if got := labelSkip(item(tc.labels), tc.opts).Reason; got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestFinalizeOpts_InvalidSelector(t *testing.T) {
	t.Parallel()

	err := finalizeOpts(&options{selector: "tier in ("})
	if err == nil || !strings.Contains(err.Error(), "--selector") {
		t.Fatalf("want a --selector error, got %v", err)
	}
}

func TestJoinLabelSelectors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		in   []string
		want string
	}{
		{[]string{"", ""}, ""},
		{[]string{"a=b", ""}, "a=b"},
		{[]string{"", " c!=d "}, "c!=d"},
		{[]string{"a=b", "c!=d"}, "a=b,c!=d"},
	} {
		if got := joinLabelSelectors(tc.in...); got != tc.want {
			t.Errorf("joinLabelSelectors(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestReadYAMLFrom_SelectorAndExcludeLabel(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "out")

	input := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: web\n  namespace: demo\n  labels: {tier: web}\n---\n" +
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: db\n  namespace: demo\n  labels: {tier: db}\n---\n" +
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: excluded\n  namespace: demo\n  labels: {tier: web, " + excludeLabel + ": \"true\"}\n"

	err := os.WriteFile(filepath.Join(inputDir, "all.yaml"), []byte(input), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	skips := normalize.NewSkipCounts("old", "new")
	opts := finalizedOpts(t, &options{outputDir: outputDir, quiet: true, selector: "tier=web"})
	opts.skips, opts.skipColumn = skips, 0

	err = readYAMLFrom(inputDir, opts)
	if err != nil {
		t.Fatal(err)
	}

	files, err := findYAMLFiles(outputDir)
	if err != nil {
		t.Fatal(err)
	}

	if len(files) != 1 || !strings.HasSuffix(files[0], filepath.Join("demo", "ConfigMap", "web.yaml")) {
		t.Fatalf("want only demo/ConfigMap/web.yaml, got %v", files)
	}

	reasons := map[string]int{}
	for _, row := range skips.Rows() {
		reasons[row.Reason] += row.Counts[0]
	}

	if reasons[skipReasonSelector] != 1 || reasons[skipReasonExcludeLabel] != 1 {
		t.Fatalf("want one skip per label reason, got %v", reasons)
	}
}

func TestCountsSkip_SelectorNotCountedOnClusterSide(t *testing.T) {
	t.Parallel()

	opts := finalizedOpts(t, &options{selector: "tier=web"})
	item := &unstructured.Unstructured{}
	item.SetAPIVersion("v1")
	item.SetKind("ConfigMap")

	if opts.countsSkip(normalize.Skip{Reason: skipReasonSelector}, item, true) {
		t.Fatal("the api-server side filters by --selector, it cannot count those skips")
	}

	if !opts.countsSkip(normalize.Skip{Reason: skipReasonExcludeLabel}, item, true) {
		t.Fatal("the api-server side lists resources with the exclude label, it counts them")
	}
}

func TestLabelSkip_SelectorBeforeExcludeLabel(t *testing.T) {
	t.Parallel()

	// The api-server never returns a resource the selector drops, so both
	// diff sides must file it under the selector, not the exclude label.
	opts := finalizedOpts(t, &options{selector: "tier=web"})
	u := &unstructured.Unstructured{}
	u.SetLabels(map[string]string{"tier": "db", excludeLabel: "true"})

	if got := labelSkip(u, opts).Reason; got != skipReasonSelector {
		t.Fatalf("got %q, want %q", got, skipReasonSelector)
	}
}

func TestReadYAMLFrom_NamespaceWarningIgnoresLabelFilter(t *testing.T) {
	t.Parallel()

	inputDir := t.TempDir()
	input := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: demo\n  labels: {tier: db}\n"

	err := os.WriteFile(filepath.Join(inputDir, "all.yaml"), []byte(input), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	opts := finalizedOpts(t, &options{
		outputDir: filepath.Join(t.TempDir(), "out"), quiet: true,
		namespacesCSV: "demo", selector: "tier=web", deferNamespaceWarning: true,
	})

	err = readYAMLFrom(inputDir, opts)
	if err != nil {
		t.Fatal(err)
	}

	if len(opts.unmatchedNamespaces) != 0 {
		t.Fatalf("demo has a resource (dropped by --selector), want no unmatched namespace, got %v", opts.unmatchedNamespaces)
	}
}

func TestRecordedFlags(t *testing.T) {
	t.Parallel()

	cmd := buildRootCmd()

	err := cmd.ParseFlags([]string{
		"-n", "a,b", "--quiet", "-o", "dir", "--context", "c", "--skip-owned",
		"--allow-unlisted", "x.y", "--allow-unlisted", "*.z",
		"--ignore-config", "/home/alice/work/rules.yaml",
		"--sealed-secrets-cert", "https://user:tok@certs.example.com/cert.pem?token=t",
	})
	if err != nil {
		t.Fatal(err)
	}

	got := recordedFlags(cmd.Flags())

	want := map[string]string{ //nolint:gosec // flag values, no credentials
		"namespaces": "a,b", "skip-owned": "true", "allow-unlisted": "x.y,*.z",
		"ignore-config": "rules.yaml", "sealed-secrets-cert": "https://certs.example.com/...",
	}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	if recordedFlags(buildRootCmd().Flags()) != nil {
		t.Fatal("no flags given: want nil, so the meta file has no empty flags map")
	}
}

func TestKindKey(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ apiVersion, kind, want string }{
		{"v1", "ConfigMap", "ConfigMap"},
		{"apps/v1", "Deployment", "Deployment.apps"},
		{"example.com/v1alpha1", "Widget", "Widget.example.com"},
	} {
		u := &unstructured.Unstructured{}
		u.SetAPIVersion(tc.apiVersion)
		u.SetKind(tc.kind)

		if got := kindKey(u); got != tc.want {
			t.Errorf("kindKey(%s %s) = %q, want %q", tc.apiVersion, tc.kind, got, tc.want)
		}
	}
}

func TestDumpMeta_RoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	want := dumpMeta{
		ClusterHost: "https://h", DumpallVersion: "v1.2.3", Context: "prod", ServerVersion: "v1.37.0",
		Flags: map[string]string{"kind": "ConfigMap"}, ResourceCount: new(3),
		Resources: map[string]int{"ConfigMap": 2, "Deployment.apps": 1},
	}

	err := writeDumpMeta(dir, want)
	if err != nil {
		t.Fatal(err)
	}

	got, err := readDumpMeta(dir)
	if err != nil {
		t.Fatal(err)
	}

	got.DumpedAt = time.Time{}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestConsumeProcessingEvents_CountsWrittenResources(t *testing.T) {
	t.Parallel()

	sent := []processingEvent{
		{writtenFile: "a", kind: "ConfigMap"},
		{writtenFile: "b", kind: "ConfigMap"},
		{writtenFile: "c", kind: "Deployment.apps"},
		{unlisted: &unlistedType{name: "x.y"}},
		{err: errors.New("write failed")},
	}

	events := make(chan processingEvent, len(sent))
	for _, e := range sent {
		events <- e
	}

	close(events)

	opts := &options{quiet: true}

	n, err := consumeProcessingEvents(events, opts)
	if err == nil {
		t.Fatal("want the write error")
	}

	want := map[string]int{"ConfigMap": 2, "Deployment.apps": 1}
	if n != 3 || !maps.Equal(opts.resourceCounts, want) {
		t.Fatalf("got %d files, counts %v; want 3, %v", n, opts.resourceCounts, want)
	}
}
