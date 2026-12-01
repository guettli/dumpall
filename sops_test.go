package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/guettli/minisops"
)

func sopsTestIdentity(t *testing.T) *age.X25519Identity {
	t.Helper()

	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}

	return id
}

func secretWithVersion(value, resourceVersion string) map[string]any {
	obj := secretObject(value)
	metadata := obj[fieldMetadata].(map[string]any) //nolint:forcetypeassert // built by secretObject
	metadata["uid"] = "0b3c6a3e-1111-2222-3333-444455556666"
	metadata["resourceVersion"] = resourceVersion

	return obj
}

func writeSecretFile(t *testing.T, outDir string, obj map[string]any, opts *options) []byte {
	t.Helper()

	opts.outputDir = outDir
	path := filepath.Join(outDir, "default", kindSecret, "my-secret.yaml")

	err := os.MkdirAll(filepath.Dir(path), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	err = writeYAML(path, obj, opts)
	if err != nil {
		t.Fatal(err)
	}

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	return b
}

func TestWriteYAML_SopsEncryptsSecret(t *testing.T) {
	t.Parallel()

	id := sopsTestIdentity(t)
	value := "fixture-sops-value"
	opts := &options{quiet: true, dumpSecrets: true, secretsAsStringData: true, sopsRecipients: []string{id.Recipient().String()}}

	enc := writeSecretFile(t, t.TempDir(), secretWithVersion(value, "42"), opts)

	if bytes.Contains(enc, []byte(value)) || !isSopsEncrypted(enc) {
		t.Fatalf("secret value not encrypted:\n%s", enc)
	}

	for _, want := range []string{"name: my-secret", "other: keep-me", "# secret uid: 0b3c6a3e-1111-2222-3333-444455556666 resourceVersion: 42", "mac_only_encrypted: true"} {
		if !bytes.Contains(enc, []byte(want)) {
			t.Errorf("want %q in plaintext part:\n%s", want, enc)
		}
	}

	plain, err := minisops.DecryptYAML(enc, id)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Contains(plain, []byte("password: "+value)) {
		t.Fatalf("decrypted file lacks the value:\n%s", plain)
	}
}

func TestWriteYAML_SopsLeavesOtherKindsAlone(t *testing.T) {
	t.Parallel()

	id := sopsTestIdentity(t)
	opts := &options{quiet: true, dumpSecrets: true, sopsRecipients: []string{id.Recipient().String()}}

	obj := map[string]any{
		testAPIVersion: "v1",
		testKindField:  "ConfigMap",
		fieldMetadata:  map[string]any{testNameField: "cm", "namespace": "default"},
		"data":         map[string]any{"key": "value"},
	}

	path := filepath.Join(t.TempDir(), "cm.yaml")

	err := writeYAML(path, obj, opts)
	if err != nil {
		t.Fatal(err)
	}

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if isSopsEncrypted(b) || !bytes.Contains(b, []byte("key: value")) {
		t.Fatalf("ConfigMap must stay plaintext:\n%s", b)
	}
}

// TestSopsReuse: an unchanged Secret keeps its encrypted file byte for byte,
// a changed one is encrypted again.
func TestSopsReuse(t *testing.T) {
	t.Parallel()

	id := sopsTestIdentity(t)
	recipients := []string{id.Recipient().String()}

	first := t.TempDir()
	enc1 := writeSecretFile(t, first, secretWithVersion("v1", "42"), &options{quiet: true, dumpSecrets: true, sopsRecipients: recipients})

	previous, err := readPreviousSecrets(first)
	if err != nil {
		t.Fatal(err)
	}

	if len(previous) != 1 {
		t.Fatalf("want 1 previous secret, got %v", previous)
	}

	newOpts := func() *options {
		return &options{quiet: true, dumpSecrets: true, sopsRecipients: recipients, previousSecrets: previous}
	}

	enc2 := writeSecretFile(t, t.TempDir(), secretWithVersion("v1", "42"), newOpts())
	if !bytes.Equal(enc1, enc2) {
		t.Fatalf("unchanged secret must keep its file.\nfirst:\n%s\nsecond:\n%s", enc1, enc2)
	}

	// The api-server changes resourceVersion on every update.
	enc3 := writeSecretFile(t, t.TempDir(), secretWithVersion("v2", "43"), newOpts())
	if bytes.Equal(enc1, enc3) {
		t.Fatal("changed secret must be encrypted again")
	}

	plain, err := minisops.DecryptYAML(enc3, id)
	if err != nil || !bytes.Contains(plain, []byte("password: v2")) {
		t.Fatalf("want new value, got %v:\n%s", err, plain)
	}

	// Same resourceVersion, but a label changed: encrypt again.
	changed := secretWithVersion("v1", "42")
	changed[fieldMetadata].(map[string]any)[testLabelsField] = map[string]any{"a": "b"} //nolint:forcetypeassert // built above

	enc4 := writeSecretFile(t, t.TempDir(), changed, newOpts())
	if bytes.Equal(enc1, enc4) {
		t.Fatal("secret with changed metadata must be encrypted again")
	}

	// Other recipients: encrypt again.
	other := sopsTestIdentity(t)

	enc5 := writeSecretFile(t, t.TempDir(), secretWithVersion("v1", "42"),
		&options{quiet: true, dumpSecrets: true, sopsRecipients: []string{other.Recipient().String()}, previousSecrets: previous})
	if bytes.Equal(enc1, enc5) {
		t.Fatal("secret for other recipients must be encrypted again")
	}
}

func TestSopsReuse_NeedsResourceVersion(t *testing.T) {
	t.Parallel()

	if got := reuseEncryptedSecret([]byte("old"), []byte("new"), ""); string(got) != "new" {
		t.Fatalf("without uid/resourceVersion the old file must not be reused, got %q", got)
	}
}

// TestRunDiff_EncryptedDump: dumpall diff decrypts a SOPS encrypted dump.
func TestRunDiff_EncryptedDump(t *testing.T) {
	id := sopsTestIdentity(t)
	t.Setenv("SOPS_AGE_KEY", id.String())

	recipients := []string{id.Recipient().String()}

	plainDir := t.TempDir()
	writeSecretFile(t, plainDir, secretWithVersion("s3cret", "42"), &options{quiet: true, dumpSecrets: true, secretsAsStringData: true})

	encDir := t.TempDir()
	writeSecretFile(t, encDir, secretWithVersion("s3cret", "42"), &options{quiet: true, dumpSecrets: true, secretsAsStringData: true, sopsRecipients: recipients})

	for _, args := range [][]string{
		{"--read-yaml-from", plainDir, encDir, "--dump-secrets"},
		{"--read-yaml-from", plainDir, encDir},
	} {
		err := runDiff(args)
		if err != nil {
			t.Errorf("%v: encrypted and plaintext dump of the same secret must not differ: %v", args, err)
		}
	}

	changedDir := t.TempDir()
	writeSecretFile(t, changedDir, secretWithVersion("changed", "43"), &options{quiet: true, dumpSecrets: true, secretsAsStringData: true, sopsRecipients: recipients})

	err := runDiff([]string{"--read-yaml-from", plainDir, changedDir, "--dump-secrets"})
	if !errors.Is(err, errDiffsFound) {
		t.Fatalf("want errDiffsFound for a changed value, got: %v", err)
	}

	t.Setenv("SOPS_AGE_KEY", sopsTestIdentity(t).String())

	err = runDiff([]string{"--read-yaml-from", plainDir, encDir, "--dump-secrets"})
	if err == nil || !strings.Contains(err.Error(), "sops decrypt") {
		t.Fatalf("want a decrypt error with a wrong key, got: %v", err)
	}
}

func TestRootCmd_SopsRequiresDumpSecrets(t *testing.T) {
	t.Parallel()

	cmd := buildRootCmd()
	cmd.SetArgs([]string{"--sops-age-recipient", "age1lzd99uklcjnc0e7d860axevet2cz99ce9pq6tzuzd05l5nr28ams36nvun", "-o", filepath.Join(t.TempDir(), "out")})
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(&bytes.Buffer{})

	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "requires --dump-secrets") {
		t.Fatalf("want error, got %v", err)
	}
}

func TestRootCmd_SopsEmptyRecipient(t *testing.T) {
	t.Parallel()

	for _, value := range []string{"", " ", "age1lzd99uklcjnc0e7d860axevet2cz99ce9pq6tzuzd05l5nr28ams36nvun,"} {
		cmd := buildRootCmd()
		cmd.SetArgs([]string{"-s", "--sops-age-recipient", value, "-o", filepath.Join(t.TempDir(), "out")})
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})

		err := cmd.Execute()
		if err == nil || !strings.Contains(err.Error(), "empty recipient") {
			t.Errorf("%q: want empty recipient error, got %v", value, err)
		}
	}
}

// TestSopsReuse_NotForFiles: in files (--read-yaml-from) values can change
// while uid and resourceVersion stay, so there is no reuse.
func TestSopsReuse_NotForFiles(t *testing.T) {
	t.Parallel()

	id := sopsTestIdentity(t)
	recipients := []string{id.Recipient().String()}

	first := t.TempDir()
	enc1 := writeSecretFile(t, first, secretWithVersion("v1", "42"), &options{quiet: true, dumpSecrets: true, sopsRecipients: recipients})

	previous, err := readPreviousSecrets(first)
	if err != nil {
		t.Fatal(err)
	}

	enc2 := writeSecretFile(t, t.TempDir(), secretWithVersion("v2-edited", "42"),
		&options{quiet: true, dumpSecrets: true, sopsRecipients: recipients, previousSecrets: previous, readYamlFrom: "manifests"})
	if bytes.Equal(enc1, enc2) {
		t.Fatal("--read-yaml-from must not reuse encrypted files")
	}
}

func TestIsSopsEncrypted_CustomResourceWithSopsField(t *testing.T) {
	t.Parallel()

	cr := []byte("apiVersion: example.com/v1\nkind: Thing\nmetadata:\n  name: x\nsops:\n  enabled: true\n")
	if isSopsEncrypted(cr) {
		t.Fatal("a top-level sops field without encrypted MAC is not a SOPS file")
	}
}

// TestRunDiff_DecryptErrorHidesValues: a plaintext value added to an
// encrypted file by hand must not show up in the error.
func TestRunDiff_DecryptErrorHidesValues(t *testing.T) {
	id := sopsTestIdentity(t)
	t.Setenv("SOPS_AGE_KEY", id.String())

	plainDir := t.TempDir()
	writeSecretFile(t, plainDir, secretWithVersion("s3cret", "42"), &options{quiet: true, dumpSecrets: true})

	encDir := t.TempDir()
	enc := writeSecretFile(t, encDir, secretWithVersion("s3cret", "42"), &options{quiet: true, dumpSecrets: true, sopsRecipients: []string{id.Recipient().String()}})

	edited := bytes.Replace(enc, []byte("data:\n"), []byte("data:\n  added: hunter2-plaintext\n"), 1)
	if bytes.Equal(edited, enc) {
		t.Fatalf("no data key in:\n%s", enc)
	}

	err := os.WriteFile(filepath.Join(encDir, "default", kindSecret, "my-secret.yaml"), edited, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = runDiff([]string{"--read-yaml-from", plainDir, encDir, "--dump-secrets"})
	if err == nil {
		t.Fatal("want decrypt error")
	}

	if strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("error leaks the value: %v", err)
	}
}
