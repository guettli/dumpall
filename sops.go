package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"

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
	sopsTopLevelKey = regexp.MustCompile(`(?m)^sops:\s*$`)

	// What differs on every encryption, even for the same input.
	sopsRandomParts = []*regexp.Regexp{
		regexp.MustCompile(`ENC\[AES256_GCM,data:[^,]*,iv:[^,]*,tag:[^,]*,type:(\w+)\]`),
		regexp.MustCompile(`(?s)-----BEGIN AGE ENCRYPTED FILE-----.*?-----END AGE ENCRYPTED FILE-----`),
		regexp.MustCompile(`lastmodified: "?[^"\n]*"?`),
		// The dumpall version: a new release must not re-encrypt everything.
		regexp.MustCompile(`(?m)^# https://github.com/guettli/dumpall version: .*$`),
	}
)

func isSopsEncrypted(b []byte) bool {
	return sopsTopLevelKey.Match(b)
}

func maskSopsRandom(b []byte) []byte {
	for _, re := range sopsRandomParts {
		b = re.ReplaceAll(b, []byte("X"))
	}

	return b
}

// reuseEncryptedSecret returns the file of the previous dump if it holds the
// same Secret: equal header (uid and resourceVersion) and equal plaintext
// parts (metadata, recipients, which values exist and their types). SOPS
// output is random, so without this every dump would change every Secret
// file in git.
func reuseEncryptedSecret(old, enc []byte, versionHeader string) []byte {
	if old == nil || versionHeader == "" || !bytes.Contains(old, []byte("# "+versionHeader+"\n")) {
		return enc
	}

	if !bytes.Equal(maskSopsRandom(old), maskSopsRandom(enc)) {
		return enc
	}

	return old
}

// readPreviousSecrets reads the encrypted Secrets of an existing dump (before
// --clean-out-dir removes it), keyed by the path relative to dir.
func readPreviousSecrets(dir string) (map[string][]byte, error) {
	previous := map[string][]byte{}

	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		// Regular files only: no symlinks out of the dump.
		if !d.Type().IsRegular() || filepath.Base(filepath.Dir(path)) != kindSecret {
			return nil
		}

		b, err := os.ReadFile(path) //nolint:gosec // the user's own dump; symlinks are skipped above
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}

		if !isSopsEncrypted(b) {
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

// sopsTopLevelBlock is the "sops:" metadata block, which sops writes last.
var sopsTopLevelBlock = regexp.MustCompile(`(?m)^sops:\s*\n(?:[ \t].*(?:\n|$)|\s*\n)*`)

// decryptSopsFiles prepares a local dump for reading: if it contains SOPS
// encrypted files, it copies the dump to a temp dir (0700, removed by the
// returned cleanup, also on Ctrl-C). With dumpSecrets the files are
// decrypted (age identities from SOPS_AGE_KEY_FILE, SOPS_AGE_KEY, ... like
// the sops CLI). Without, only the sops metadata is dropped: the values are
// redacted anyway.
func decryptSopsFiles(path string, dumpSecrets bool) (string, func(), error) {
	noop := func() {}

	var encrypted []string

	err := filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}

		b, err := os.ReadFile(p) //nolint:gosec // the user's own dump; symlinks are skipped above
		if err != nil {
			return fmt.Errorf("reading %s: %w", p, err)
		}

		if isSopsEncrypted(b) {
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

	err = filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}

		return copyDecrypted(root, p, tmp, dumpSecrets)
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

func copyDecrypted(root, src, tmp string, dumpSecrets bool) error {
	b, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("reading %s: %w", src, err)
	}

	if isSopsEncrypted(b) {
		if dumpSecrets {
			b, err = minisops.DecryptYAML(b)
			if err != nil {
				return fmt.Errorf("sops decrypt %s (age identities are read like the sops CLI does, e.g. SOPS_AGE_KEY_FILE): %w", src, err)
			}
		} else {
			b = sopsTopLevelBlock.ReplaceAll(b, nil)
		}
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
