package main

// Sealed Secrets (https://github.com/bitnami-labs/sealed-secrets): with
// --sealed-secrets-cert or --sealed-secrets-controller, dumpall writes each
// Secret as a SealedSecret: no key is needed where the dump is applied, the
// controller creates the Secret again. Sealing and unsealing are done by the
// kubeseal library, so the files are the same as `kubeseal` writes.

import (
	"bytes"
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"

	ssv1alpha1 "github.com/bitnami/sealed-secrets/pkg/apis/sealedsecrets/v1alpha1"
	sscrypto "github.com/bitnami/sealed-secrets/pkg/crypto"
	"github.com/bitnami/sealed-secrets/pkg/kubeseal"
	"github.com/guettli/kubenorm/normalize"
	"github.com/spf13/pflag"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	yaml "sigs.k8s.io/yaml/goyaml.v3"
)

const (
	kindSealedSecret       = "SealedSecret"
	sealedSecretsGroup     = "bitnami.com"
	sealedSecretsKeyLabel  = "sealedsecrets.bitnami.com/sealed-secrets-key"
	sealedSecretsKeyHelp   = "the controller's private key: dumpall diff -s --sealed-secrets-key (e.g. from 'kubectl get secret -n kube-system -l " + sealedSecretsKeyLabel + " -o yaml')"
	sealedValueMinBase64   = 300 // RSA-2048 alone gives 256 bytes (344 in base64)
	sealedCertHeaderPrefix = "sealed-secrets cert: "
)

// sealer seals Secrets with the public key of a Sealed Secrets controller.
type sealer struct {
	pubKey      *rsa.PublicKey
	fingerprint string
}

// loadSealer reads the certificate like kubeseal does: from a file or URL
// (cert), or from the controller through the api-server proxy (controller,
// "namespace/name"), read with kc. An expired certificate is an error.
func loadSealer(cert, controller string, kc *kubeconfigOptions) (*sealer, error) {
	var (
		controllerNs, controllerName string
		clientConfig                 kubeseal.ClientConfig
	)

	if cert == "" {
		ns, name, ok := strings.Cut(controller, "/")
		if !ok || ns == "" || name == "" {
			return nil, fmt.Errorf("--sealed-secrets-controller: want namespace/name, got %q", controller)
		}

		controllerNs, controllerName = ns, name
		clientConfig = kubeClientConfig(kc)
	}

	r, err := kubeseal.OpenCert(context.Background(), clientConfig, controllerNs, controllerName, cert)
	if err != nil {
		return nil, fmt.Errorf("reading the Sealed Secrets certificate: %w", err)
	}

	defer r.Close()

	pubKey, err := kubeseal.ParseKey(r)
	if err != nil {
		return nil, fmt.Errorf("parsing the Sealed Secrets certificate: %w", err)
	}

	fingerprint, err := sscrypto.PublicKeyFingerprint(pubKey)
	if err != nil {
		return nil, fmt.Errorf("fingerprint of the Sealed Secrets certificate: %w", err)
	}

	return &sealer{pubKey: pubKey, fingerprint: fingerprint}, nil
}

// noNamespaceConfig: kubeseal.Seal asks the kubeconfig for a namespace only
// for a Secret without one. Dumped Secrets always have one.
type noNamespaceConfig struct{}

func (noNamespaceConfig) ClientConfig() (*rest.Config, error) {
	return nil, errors.New("no kubeconfig needed")
}

func (noNamespaceConfig) Namespace() (string, bool, error) { return "", false, nil }

// seal turns a (normalized) Secret into a SealedSecret, like
// `kubeseal -o yaml` does. The scope comes from the Secret's annotations
// (strict by default: bound to namespace and name).
func (s *sealer) seal(secret map[string]any) (map[string]any, error) {
	in, err := json.Marshal(secret)
	if err != nil {
		return nil, fmt.Errorf("encoding the Secret: %w", err)
	}

	var out bytes.Buffer

	err = kubeseal.Seal(noNamespaceConfig{}, "yaml", bytes.NewReader(in), &out, scheme.Codecs, s.pubKey, ssv1alpha1.DefaultScope, true, "", "")
	if err != nil {
		return nil, fmt.Errorf("sealing: %w", err)
	}

	return decodeK8sYAML(out.Bytes())
}

// decodeK8sYAML reads the output of a kube encoder and drops the
// "creationTimestamp: null" fields it writes for unset timestamps.
func decodeK8sYAML(b []byte) (map[string]any, error) {
	var obj map[string]any

	err := yaml.Unmarshal(b, &obj)
	if err != nil {
		return nil, fmt.Errorf("decoding YAML: %w", err)
	}

	dropNullCreationTimestamps(obj)

	return obj, nil
}

func dropNullCreationTimestamps(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}

	if ts, ok := m["creationTimestamp"]; ok && ts == nil {
		delete(m, "creationTimestamp")
	}

	for _, child := range m {
		dropNullCreationTimestamps(child)
	}
}

// sealedVersionHeader extends the reuse header with the certificate: a file
// sealed for another controller must not be reused.
func (s *sealer) versionHeader(obj map[string]any) string {
	h := secretVersionHeader(obj)
	if h == "" {
		return ""
	}

	return h + " " + sealedCertHeaderPrefix + s.fingerprint
}

var warnSealedKeysOnce sync.Once

// warnIfSealingKeys: the controller's private keys are Secrets, too. Sealed
// with themselves, they can't be restored from the dump.
func warnIfSealingKeys(obj map[string]any) {
	metadata, _ := obj[fieldMetadata].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)

	if _, ok := labels[sealedSecretsKeyLabel]; !ok {
		return
	}

	warnSealedKeysOnce.Do(func() {
		fmt.Fprintln(warnOut, "Warning: the Sealed Secrets keys are sealed with themselves and can't be restored from this dump. Back them up separately.")
	})
}

// isCoreSecret: a core/v1 Secret, not a custom resource of kind Secret.
func isCoreSecret(obj map[string]any) bool {
	return obj["kind"] == kindSecret && obj["apiVersion"] == "v1"
}

// createdBySealedSecret: the controller created this Secret from a
// SealedSecret, which is the source. Sealing the Secret, too, would give two
// SealedSecrets for the same name. The controller sets no owner reference
// with the skip-set-owner-references annotation or in patch mode, so a
// SealedSecret of the same namespace and name counts, too.
func createdBySealedSecret(item *unstructured.Unstructured, sealedSecretNames map[string]struct{}) bool {
	if !isCoreSecret(item.Object) {
		return false
	}

	if _, ok := sealedSecretNames[item.GetNamespace()+"/"+item.GetName()]; ok {
		return true
	}

	return ownedBySealedSecret(item)
}

// ownedBySealedSecret: the Secret has a SealedSecret as controller.
func ownedBySealedSecret(item *unstructured.Unstructured) bool {
	if !isCoreSecret(item.Object) {
		return false
	}

	for _, ref := range item.GetOwnerReferences() {
		if ref.Kind == kindSealedSecret && strings.HasPrefix(ref.APIVersion, sealedSecretsGroup+"/") &&
			ref.Controller != nil && *ref.Controller {
			return true
		}
	}

	return false
}

var (
	sealedKind       = regexp.MustCompile(`(?m)^kind: SealedSecret\s*$`)
	sealedAPIVersion = regexp.MustCompile(`(?m)^apiVersion: bitnami\.com/`)
	// An encrypted value of encryptedData: random on every sealing.
	sealedRandomValue = regexp.MustCompile(`(?m)^(\s+.+?: )[A-Za-z0-9+/]{` + fmt.Sprint(sealedValueMinBase64) + `,}={0,2}$`)
)

// isDumpallSealed: a SealedSecret written by dumpall in place of a Secret.
// It lives in the Secret directory of the dump; SealedSecrets of the cluster
// live in bitnami.com_SealedSecret.
func isDumpallSealed(path string, b []byte) bool {
	return dirName(path) == kindSecret && sealedKind.Match(b) && sealedAPIVersion.Match(b)
}

func maskSealedRandom(b []byte) []byte {
	return sealedRandomValue.ReplaceAll(b, []byte("${1}SEALED"))
}

// unsealToSecret decrypts a SealedSecret file with the controller's private
// keys (files like `kubeseal --recovery-unseal --recovery-private-key` reads).
func unsealToSecret(b []byte, keyFiles []string) ([]byte, error) {
	var out bytes.Buffer

	err := kubeseal.UnsealSealedSecret(&out, bytes.NewReader(b), keyFiles, "yaml", scheme.Codecs)
	if err != nil {
		return nil, fmt.Errorf("unsealing: %w", err)
	}

	obj, err := decodeK8sYAML(out.Bytes())
	if err != nil {
		return nil, err
	}

	// Unseal sets the SealedSecret as owner, like the controller does. The
	// Secret in the cluster was not owned (owned ones are not sealed).
	metadata, _ := obj[fieldMetadata].(map[string]any)
	delete(metadata, "ownerReferences")

	return encodeYAML(obj)
}

// redactedSecretFromSealed builds the Secret of a SealedSecret without
// decrypting: the keys of encryptedData with redacted values. That is what
// the dump of the Secret looks like without --dump-secrets.
func redactedSecretFromSealed(b []byte) ([]byte, error) {
	var sealed struct {
		Metadata struct {
			Name      string `yaml:"name"`
			Namespace string `yaml:"namespace"`
		} `yaml:"metadata"`
		Spec struct {
			EncryptedData map[string]any `yaml:"encryptedData"`
			Template      map[string]any `yaml:"template"`
		} `yaml:"spec"`
	}

	err := yaml.Unmarshal(b, &sealed)
	if err != nil {
		return nil, fmt.Errorf("decoding SealedSecret: %w", err)
	}

	metadata, _ := sealed.Spec.Template[fieldMetadata].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
	}

	metadata["name"] = sealed.Metadata.Name
	metadata["namespace"] = sealed.Metadata.Namespace

	data := map[string]any{}
	for key := range sealed.Spec.EncryptedData {
		data[key] = normalize.RedactionMarker
	}

	secret := map[string]any{
		"apiVersion":  "v1",
		"kind":        kindSecret,
		fieldMetadata: metadata,
		"data":        data,
	}

	for _, field := range []string{"type", "immutable"} {
		if v, ok := sealed.Spec.Template[field]; ok {
			secret[field] = v
		}
	}

	return encodeYAML(secret)
}

func encodeYAML(obj map[string]any) ([]byte, error) {
	var buf bytes.Buffer

	err := normalize.Encode(&buf, obj)
	if err != nil {
		return nil, fmt.Errorf("encoding YAML: %w", err)
	}

	return buf.Bytes(), nil
}

// dumpHasSealedSecrets: does the dump contain SealedSecrets written by
// dumpall? Then Secrets owned by a SealedSecret are skipped on both sides
// of a diff, like the dump skipped them.
func dumpHasSealedSecrets(path string) bool {
	found := false

	_ = walkDumpFiles(path, func(p string) error {
		if dirName(p) != kindSecret {
			return nil
		}

		b, err := os.ReadFile(p)
		if err == nil && isDumpallSealed(p, b) {
			found = true

			return errFound
		}

		return nil
	})

	return found
}

var errFound = errors.New("found")

var sealedSecretsGVR = schema.GroupVersionResource{Group: sealedSecretsGroup, Version: "v1alpha1", Resource: "sealedsecrets"}

// listSealedSecretNames returns namespace/name of all SealedSecrets in the
// cluster. Without the CRD there are none.
func listSealedSecretNames(client dynamic.Interface) (map[string]struct{}, error) {
	names := map[string]struct{}{}

	list, err := client.Resource(sealedSecretsGVR).List(context.TODO(), meta.ListOptions{})
	if apierrors.IsNotFound(err) {
		return names, nil
	}

	if err != nil {
		return nil, fmt.Errorf("listing SealedSecrets: %w", err)
	}

	for _, item := range list.Items {
		names[item.GetNamespace()+"/"+item.GetName()] = struct{}{}
	}

	return names, nil
}

const sealedKeyFlagHelp = "Private key(s) of the Sealed Secrets controller (PEM, or the key Secrets as YAML: 'kubectl get secret -n kube-system -l " + sealedSecretsKeyLabel + " -o yaml'), to compare the values of SealedSecrets written by --sealed-secrets-cert. Needed with --dump-secrets (-s)"

// setupSealing checks the --sealed-secrets-* flags and loads the certificate
// before anything is read from the api-server.
func setupSealing(cmd interface{ Flags() *pflag.FlagSet }, opts *options) error {
	certSet := cmd.Flags().Changed("sealed-secrets-cert")
	controllerSet := cmd.Flags().Changed("sealed-secrets-controller")

	if !certSet && !controllerSet {
		return nil
	}

	switch {
	case certSet && controllerSet:
		return errors.New("--sealed-secrets-cert and --sealed-secrets-controller are mutually exclusive")
	case !opts.dumpSecrets:
		return errors.New("--sealed-secrets-cert/--sealed-secrets-controller require --dump-secrets (-s)")
	case len(opts.sopsRecipients) > 0:
		return errors.New("--sops-age-recipient and --sealed-secrets-* are mutually exclusive")
	}

	opts.sealedSecretsCert = strings.TrimSpace(opts.sealedSecretsCert)
	opts.sealedSecretsController = strings.TrimSpace(opts.sealedSecretsController)

	// `--sealed-secrets-cert "$UNSET"` must not silently write plaintext.
	if opts.sealedSecretsCert == "" && opts.sealedSecretsController == "" {
		return errors.New("--sealed-secrets-cert/--sealed-secrets-controller: empty value")
	}

	s, err := loadSealer(opts.sealedSecretsCert, opts.sealedSecretsController, opts.kubeconfig)
	if err != nil {
		return err
	}

	opts.sealer = s
	opts.skipSealedSecretOwned = true

	return nil
}
