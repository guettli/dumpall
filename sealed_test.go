package main

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sscrypto "github.com/bitnami/sealed-secrets/pkg/crypto"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// sealedTestKeys writes a controller key pair like the controller creates
// one: the certificate (for sealing) and the private key (for unsealing).
func sealedTestKeys(t *testing.T) (string, string) {
	t.Helper()

	key, cert, err := sscrypto.GeneratePrivateKeyAndCert(2048, time.Hour, "sealed-secret")
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")

	err = os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	return certFile, keyFile
}

// sealableSecret: like secretWithVersion, but with a valid base64 value, as
// the api-server returns it.
func sealableSecret(value, resourceVersion string) map[string]any {
	obj := secretWithVersion(value, resourceVersion)
	obj["data"] = map[string]any{"password": base64.StdEncoding.EncodeToString([]byte(value))}

	return obj
}

func testSealer(t *testing.T, certFile string) *sealer {
	t.Helper()

	s, err := loadSealer(certFile, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	return s
}

func TestWriteYAML_SealsSecret(t *testing.T) {
	t.Parallel()

	certFile, keyFile := sealedTestKeys(t)
	value := "fixture-sealed-value"
	opts := &options{quiet: true, dumpSecrets: true, secretsAsStringData: true, sealer: testSealer(t, certFile)}

	sealed := writeSecretFile(t, t.TempDir(), sealableSecret(value, "42"), opts)

	if bytes.Contains(sealed, []byte(value)) || bytes.Contains(sealed, []byte(base64.StdEncoding.EncodeToString([]byte(value)))) {
		t.Fatalf("secret value not sealed:\n%s", sealed)
	}

	for _, want := range []string{"kind: SealedSecret", "apiVersion: bitnami.com/v1alpha1", "name: my-secret", "other: keep-me", "# secret uid: 0b3c6a3e-1111-2222-3333-444455556666 resourceVersion: 42 sealed-secrets cert: SHA256:", "password: "} {
		if !bytes.Contains(sealed, []byte(want)) {
			t.Errorf("want %q in:\n%s", want, sealed)
		}
	}

	if bytes.Contains(sealed, []byte("creationTimestamp")) {
		t.Errorf("no creationTimestamp: null wanted:\n%s", sealed)
	}

	if !isDumpallSealed(filepath.Join("default", kindSecret, "my-secret.yaml"), sealed) {
		t.Fatal("isDumpallSealed must detect the file")
	}

	plain, err := unsealToSecret(sealed, []string{keyFile})
	if err != nil {
		t.Fatal(err)
	}

	// Unseal returns data (base64).
	if !bytes.Contains(plain, []byte("password: "+base64.StdEncoding.EncodeToString([]byte(value)))) || bytes.Contains(plain, []byte("ownerReferences")) {
		t.Fatalf("unexpected unsealed Secret:\n%s", plain)
	}
}

func TestSealedReuse(t *testing.T) {
	t.Parallel()

	certFile, _ := sealedTestKeys(t)
	s := testSealer(t, certFile)

	first := t.TempDir()
	sealed1 := writeSecretFile(t, first, sealableSecret("v1", "42"), &options{quiet: true, dumpSecrets: true, sealer: s})

	previous, err := readPreviousSecrets(first)
	if err != nil {
		t.Fatal(err)
	}

	if len(previous) != 1 {
		t.Fatalf("want 1 previous secret, got %d", len(previous))
	}

	newOpts := func(s *sealer) *options {
		return &options{quiet: true, dumpSecrets: true, sealer: s, previousSecrets: previous}
	}

	sealed2 := writeSecretFile(t, t.TempDir(), sealableSecret("v1", "42"), newOpts(s))
	if !bytes.Equal(sealed1, sealed2) {
		t.Fatalf("unchanged secret must keep its file.\nfirst:\n%s\nsecond:\n%s", sealed1, sealed2)
	}

	sealed3 := writeSecretFile(t, t.TempDir(), sealableSecret("v2", "43"), newOpts(s))
	if bytes.Equal(sealed1, sealed3) {
		t.Fatal("changed secret must be sealed again")
	}

	changed := sealableSecret("v1", "42")
	changed[fieldMetadata].(map[string]any)[testLabelsField] = map[string]any{"a": "b"} //nolint:forcetypeassert // built above

	sealed4 := writeSecretFile(t, t.TempDir(), changed, newOpts(s))
	if bytes.Equal(sealed1, sealed4) {
		t.Fatal("secret with changed metadata must be sealed again")
	}

	otherCert, _ := sealedTestKeys(t)

	sealed5 := writeSecretFile(t, t.TempDir(), sealableSecret("v1", "42"), newOpts(testSealer(t, otherCert)))
	if bytes.Equal(sealed1, sealed5) {
		t.Fatal("secret for another controller must be sealed again")
	}
}

func TestOwnedBySealedSecret(t *testing.T) {
	t.Parallel()

	yes := true
	item := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": kindSecret}}
	item.SetOwnerReferences([]meta.OwnerReference{{APIVersion: "bitnami.com/v1alpha1", Kind: kindSealedSecret, Name: "x", Controller: &yes}})

	if !ownedBySealedSecret(item) {
		t.Fatal("want owned")
	}

	item.SetOwnerReferences([]meta.OwnerReference{{APIVersion: "example.com/v1", Kind: kindSealedSecret, Name: "x", Controller: &yes}})

	if ownedBySealedSecret(item) {
		t.Fatal("other group: not owned")
	}

	// Patch mode / skip-set-owner-references: no owner reference, but a
	// SealedSecret of the same name.
	plain := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": kindSecret}}
	plain.SetNamespace("ns")
	plain.SetName("x")

	if createdBySealedSecret(plain, nil) {
		t.Fatal("no SealedSecret: not created by one")
	}

	if !createdBySealedSecret(plain, map[string]struct{}{"ns/x": {}}) {
		t.Fatal("SealedSecret of the same name: created by it")
	}
}

// TestWriteYAML_SealsOnlyCoreSecrets: a custom resource of kind Secret is
// no core Secret and is written as it is.
func TestWriteYAML_SealsOnlyCoreSecrets(t *testing.T) {
	t.Parallel()

	certFile, _ := sealedTestKeys(t)
	obj := sealableSecret("v", "1")
	obj[testAPIVersion] = "example.com/v1"

	b := writeSecretFile(t, t.TempDir(), obj, &options{quiet: true, dumpSecrets: true, sealer: testSealer(t, certFile)})
	if bytes.Contains(b, []byte("SealedSecret")) {
		t.Fatalf("custom resource sealed:\n%s", b)
	}
}

// TestRunDiff_SealedDump: dumpall diff unseals SealedSecrets written by
// dumpall with the controller's key; without -s no key is needed.
func TestRunDiff_SealedDump(t *testing.T) {
	t.Parallel()

	certFile, keyFile := sealedTestKeys(t)
	s := testSealer(t, certFile)

	// Like the api-server returns it: all values in data.
	plainDir := t.TempDir()
	writeSecretFile(t, plainDir, sealableSecret("s3cret", "42"), &options{quiet: true, dumpSecrets: true})

	sealedDir := t.TempDir()
	writeSecretFile(t, sealedDir, sealableSecret("s3cret", "42"), &options{quiet: true, dumpSecrets: true, secretsAsStringData: true, sealer: s})

	for _, args := range [][]string{
		{"--read-yaml-from", plainDir, sealedDir, "--dump-secrets", "--sealed-secrets-key", keyFile},
		{"--read-yaml-from", plainDir, sealedDir},
	} {
		err := runDiff(args)
		if err != nil {
			t.Errorf("%v: sealed and plaintext dump of the same secret must not differ: %v", args, err)
		}
	}

	changedDir := t.TempDir()
	writeSecretFile(t, changedDir, sealableSecret("changed", "43"), &options{quiet: true, dumpSecrets: true, secretsAsStringData: true, sealer: s})

	err := runDiff([]string{"--read-yaml-from", plainDir, changedDir, "--dump-secrets", "--sealed-secrets-key", keyFile})
	if !errors.Is(err, errDiffsFound) {
		t.Fatalf("want errDiffsFound for a changed value, got: %v", err)
	}

	err = runDiff([]string{"--read-yaml-from", plainDir, sealedDir, "--dump-secrets"})
	if err == nil || !strings.Contains(err.Error(), "--sealed-secrets-key") {
		t.Fatalf("want an error asking for the key, got: %v", err)
	}

	_, otherKey := sealedTestKeys(t)

	err = runDiff([]string{"--read-yaml-from", plainDir, sealedDir, "--dump-secrets", "--sealed-secrets-key", otherKey})
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("want an unseal error without the value, got: %v", err)
	}
}

// TestRunDiff_SealedDumpSkipsOwned: Secrets created by a SealedSecret are
// not in a sealed dump, so the diff skips them on the other side, too.
func TestRunDiff_SealedDumpSkipsOwned(t *testing.T) {
	t.Parallel()

	certFile, _ := sealedTestKeys(t)

	plainDir := t.TempDir()
	writeSecretFile(t, plainDir, sealableSecret("s3cret", "42"), &options{quiet: true, dumpSecrets: true})

	owned := sealableSecret("from-sealed-secret", "7")
	owned[fieldMetadata].(map[string]any)[testNameField] = "owned"                                                                                                                                    //nolint:forcetypeassert // built by secretObject
	owned[fieldMetadata].(map[string]any)["ownerReferences"] = []any{map[string]any{"apiVersion": "bitnami.com/v1alpha1", "kind": kindSealedSecret, "name": "owned", "uid": "u", "controller": true}} //nolint:forcetypeassert // built by secretObject

	err := writeYAML(filepath.Join(plainDir, "default", kindSecret, "owned.yaml"), owned, &options{quiet: true, dumpSecrets: true, outputDir: plainDir})
	if err != nil {
		t.Fatal(err)
	}

	sealedDir := t.TempDir()
	writeSecretFile(t, sealedDir, sealableSecret("s3cret", "42"), &options{quiet: true, dumpSecrets: true, sealer: testSealer(t, certFile)})

	err = runDiff([]string{"--read-yaml-from", plainDir, sealedDir})
	if err != nil {
		t.Fatalf("the owned Secret must be skipped: %v", err)
	}
}

func TestRootCmd_SealedSecretsFlags(t *testing.T) {
	t.Parallel()

	certFile, _ := sealedTestKeys(t)

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--sealed-secrets-cert", certFile}, "require --dump-secrets"},
		{[]string{"-s", "--sealed-secrets-cert", ""}, "empty value"},
		{[]string{"-s", "--sealed-secrets-cert", certFile, "--sealed-secrets-controller", "a/b"}, "mutually exclusive"},
		{[]string{"-s", "--sealed-secrets-cert", certFile, "--sops-age-recipient", "age1lzd99uklcjnc0e7d860axevet2cz99ce9pq6tzuzd05l5nr28ams36nvun"}, "mutually exclusive"},
		{[]string{"-s", "--sealed-secrets-controller", "no-slash"}, "namespace/name"},
		{[]string{"-s", "--sealed-secrets-cert", filepath.Join(t.TempDir(), "missing.pem")}, "certificate"},
	} {
		cmd := buildRootCmd()
		cmd.SetArgs(append(tc.args, "-o", filepath.Join(t.TempDir(), "out")))
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})

		err := cmd.Execute()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: want error with %q, got %v", tc.args, tc.want, err)
		}
	}
}

// TestLoadSealer_URL: the certificate can come from a URL, like kubeseal --cert.
func TestLoadSealer_URL(t *testing.T) {
	t.Parallel()

	certFile, _ := sealedTestKeys(t)

	pemBytes, err := os.ReadFile(certFile)
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(pemBytes)
	}))
	defer srv.Close()

	fromURL, err := loadSealer(srv.URL+"/v1/cert.pem", "", nil)
	if err != nil {
		t.Fatal(err)
	}

	if fromURL.fingerprint != testSealer(t, certFile).fingerprint {
		t.Fatal("want the same certificate from the URL and the file")
	}
}
