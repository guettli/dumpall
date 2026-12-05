package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/guettli/minisops"
)

// sopsEncryptedRegex: only the values are encrypted. Name, labels and
// annotations stay readable, so the dump can still be diffed and grepped.
const sopsEncryptedRegex = "^(data|stringData)$"

// encryptSecret encrypts a Secret YAML with SOPS (age). The MAC covers only
// the encrypted values (mac_only_encrypted), so changing a label in git does
// not break the file.
func encryptSecret(plain []byte, recipients []string) ([]byte, error) {
	enc, err := minisops.EncryptYAML(plain, minisops.EncryptOptions{
		Recipients:       recipients,
		EncryptedRegex:   sopsEncryptedRegex,
		MACOnlyEncrypted: true,
		Indent:           2,
	})
	if err != nil {
		return nil, fmt.Errorf("sops encrypt: %w", err)
	}

	return enc, nil
}

// secretVersionHeader is written as a comment into encrypted Secrets. The
// resourceVersion changes with every update of the Secret, so an equal
// header (and equal plaintext parts) means equal secret values.
func secretVersionHeader(obj map[string]any) string {
	metadata, _ := obj["metadata"].(map[string]any)
	uid, _ := metadata["uid"].(string)
	rv, _ := metadata["resourceVersion"].(string)

	if uid == "" || rv == "" {
		return ""
	}

	return fmt.Sprintf("secret uid: %s resourceVersion: %s", uid, rv)
}

var (
	// A top-level "sops:" key alone could be a field of a custom resource,
	// so the encrypted MAC is required, too.
	sopsTopLevelKey = regexp.MustCompile(`(?m)^sops:\s*$`)
	sopsMAC         = regexp.MustCompile(`(?m)^\s+mac: ENC\[AES256_GCM,`)

	// What differs on every encryption, even for the same input, and the
	// replacement that keeps what does not (the type of a value).
	sopsRandomParts = []struct {
		re   *regexp.Regexp
		with string
	}{
		{regexp.MustCompile(`ENC\[AES256_GCM,data:[^,\]]*,iv:[^,\]]*,tag:[^,\]]*,type:(\w+)\]`), "ENC[type:$1]"},
		{regexp.MustCompile(`(?s)-----BEGIN AGE ENCRYPTED FILE-----.*?-----END AGE ENCRYPTED FILE-----`), "AGE"},
		{regexp.MustCompile(`(?m)^(\s+)lastmodified: "[^"\n]*"$`), "${1}lastmodified: X"},
		// The dumpall version: a new release must not re-encrypt everything.
		{regexp.MustCompile(`(?m)^# https://github.com/guettli/dumpall version: .*$`), "# dumpall version: X"},
	}
)

func isSopsEncrypted(b []byte) bool {
	return sopsTopLevelKey.Match(b) && sopsMAC.Match(b)
}

func maskSopsRandom(b []byte) []byte {
	for _, part := range sopsRandomParts {
		b = part.re.ReplaceAll(b, []byte(part.with))
	}

	return b
}

// maskRandom masks what differs on every SOPS encryption or sealing.
func maskRandom(b []byte) []byte {
	return maskSealedRandom(maskSopsRandom(b))
}

// dirName is the name of the directory a file is in ("Secret" for
// ns/Secret/name.yaml).
func dirName(path string) string {
	return filepath.Base(filepath.Dir(path))
}

// reuseEncryptedSecret returns the file of the previous dump if it holds the
// same Secret: equal header (uid and resourceVersion, the certificate for
// Sealed Secrets) and equal plaintext parts (metadata, recipients, which
// values exist and their types). SOPS and Sealed Secrets output is random, so without this every dump would change every Secret
// file in git. Only for objects read from the api-server: there the
// resourceVersion changes with every update. In files (--read-yaml-from)
// values can change while uid and resourceVersion stay.
func reuseEncryptedSecret(old, enc []byte, versionHeader string) []byte {
	if old == nil || versionHeader == "" || !bytes.Contains(old, []byte("# "+versionHeader+"\n")) {
		return enc
	}

	if !bytes.Equal(maskRandom(old), maskRandom(enc)) {
		return enc
	}

	return old
}

// readPreviousSecrets reads the encrypted (SOPS) or sealed Secrets of an existing dump (before
// --clean-out-dir removes it), keyed by the path relative to dir.
func readPreviousSecrets(dir string) (map[string][]byte, error) {
	previous := map[string][]byte{}

	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		// Regular files only: no symlinks out of the dump.
		if !d.Type().IsRegular() || dirName(path) != kindSecret {
			return nil
		}

		b, err := os.ReadFile(path) //nolint:gosec // the user's own dump; symlinks are skipped above
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}

		if !isSopsEncrypted(b) && !isDumpallSealed(path, b) {
			return nil
		}

		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return fmt.Errorf("relative path of %s: %w", path, err)
		}

		previous[rel] = b

		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return previous, nil
	}

	if err != nil {
		return nil, fmt.Errorf("reading the previous dump %s: %w", dir, err)
	}

	return previous, nil
}

// redactDecryptError: the sops code quotes a value that is not valid
// ciphertext ("Input string hunter2 does not match sops' data format"),
// for example a plaintext value added to an encrypted file by hand.
func redactDecryptError(err error) string {
	msg := err.Error()
	if strings.Contains(msg, "Input string") || strings.Contains(msg, "Could not decrypt value") {
		return "a value is not valid SOPS ciphertext (added or edited by hand?)"
	}

	return msg
}

// sopsTopLevelBlock is the "sops:" metadata block, which sops writes last.
var sopsTopLevelBlock = regexp.MustCompile(`(?m)^sops:\s*\n(?:[ \t].*(?:\n|$)|\s*\n)*`)

// decryptDumpFiles prepares a local dump for reading: if it contains SOPS
// encrypted files or SealedSecrets written by dumpall, it copies the dump to
// a temp dir (0700, removed by the returned cleanup, also on Ctrl-C).
//
// With dumpSecrets the files are decrypted: SOPS with the age identities
// from SOPS_AGE_KEY_FILE, SOPS_AGE_KEY, ... like the sops CLI, SealedSecrets
// with sealedKeys (the controller's private keys). Without, the sops
// metadata is dropped and SealedSecrets become Secrets with their keys: the
// values are redacted anyway.
func decryptDumpFiles(path string, dumpSecrets bool, sealedKeys []string) (string, func(), error) {
	noop := func() {}

	var encrypted []string

	err := walkDumpFiles(path, func(p string) error {
		b, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("reading %s: %w", p, err)
		}

		if isSopsEncrypted(b) || isDumpallSealed(p, b) {
			encrypted = append(encrypted, p)
		}

		return nil
	})
	if err != nil {
		return "", noop, fmt.Errorf("reading %s: %w", path, err)
	}

	if len(encrypted) == 0 {
		return path, noop, nil
	}

	tmp, remove, err := makeTempDir("dumpall-sops-*")
	if err != nil {
		return "", noop, err
	}

	info, err := os.Stat(path)
	if err != nil {
		remove()

		return "", noop, fmt.Errorf("inspecting %s: %w", path, err)
	}

	root := path
	if !info.IsDir() {
		root = filepath.Dir(path)
	}

	err = walkDumpFiles(path, func(p string) error {
		return copyDecrypted(root, p, tmp, dumpSecrets, sealedKeys)
	})
	if err != nil {
		remove()

		return "", noop, fmt.Errorf("copying %s: %w", path, err)
	}

	rel, err := filepath.Rel(root, path)
	if err != nil {
		remove()

		return "", noop, fmt.Errorf("relative path of %s: %w", path, err)
	}

	return filepath.Join(tmp, rel), remove, nil
}

// walkDumpFiles calls fn for every file below path, like kubenorm reads a
// directory: hidden directories (.git) are skipped, symlinks to files are
// followed.
func walkDumpFiles(path string, fn func(string) error) error {
	return filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error { //nolint:wrapcheck // wrapped by the callers
		if err != nil {
			return err
		}

		if d.IsDir() {
			if p != path && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}

			return nil
		}

		info, err := os.Stat(p)
		if err != nil || !info.Mode().IsRegular() {
			return nil //nolint:nilerr // broken symlinks are skipped, like the dump readers do
		}

		return fn(p)
	})
}

func copyDecrypted(root, src, tmp string, dumpSecrets bool, sealedKeys []string) error {
	// Ctrl-C removes the temp dir: hold the gate, so a removed dir is not
	// created again with a decrypted file in it.
	err := beginWrite()
	if err != nil {
		return err
	}

	defer writeGate.RUnlock()

	b, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("reading %s: %w", src, err)
	}

	b, err = decryptFile(src, b, dumpSecrets, sealedKeys)
	if err != nil {
		return err
	}

	rel, err := filepath.Rel(root, src)
	if err != nil {
		return fmt.Errorf("relative path of %s: %w", src, err)
	}

	dst := filepath.Join(tmp, rel)

	err = os.MkdirAll(filepath.Dir(dst), 0o700)
	if err != nil {
		return fmt.Errorf("creating %s: %w", filepath.Dir(dst), err)
	}

	err = os.WriteFile(dst, b, 0o600) //nolint:gosec // dst is below our own temp dir
	if err != nil {
		return fmt.Errorf("writing %s: %w", dst, err)
	}

	return nil
}

func decryptFile(src string, b []byte, dumpSecrets bool, sealedKeys []string) ([]byte, error) {
	var err error

	switch {
	case isDumpallSealed(src, b):
		if !dumpSecrets {
			b, err = redactedSecretFromSealed(b)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", src, err)
			}

			return b, nil
		}

		if len(sealedKeys) == 0 {
			return nil, fmt.Errorf("%s is a SealedSecret: comparing the values needs %s", src, sealedSecretsKeyHelp)
		}

		b, err = unsealToSecret(b, sealedKeys)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", src, err)
		}
	case isSopsEncrypted(b):
		if dumpSecrets {
			b, err = minisops.DecryptYAML(b)
			if err != nil {
				return nil, fmt.Errorf("sops decrypt %s (age identities are read like the sops CLI does, e.g. SOPS_AGE_KEY_FILE): %s", src, redactDecryptError(err)) //nolint:err113 // the cause is redacted on purpose
			}
		} else {
			b = sopsTopLevelBlock.ReplaceAll(b, nil)
		}
	}

	return b, nil
}
