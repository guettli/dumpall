package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/guettli/kubenorm/normalize"
	"github.com/spf13/cobra"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

var secretsGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

type secretOpts struct {
	namespace string
	base64    bool
}

// buildSecretCmd builds `dumpall secret`: one or more Secrets to stdout,
// with readable values and without the fields the api-server sets, so the
// output can be edited and applied to any cluster.
func buildSecretCmd(kubeconfig *kubeconfigOptions) *cobra.Command {
	var s secretOpts

	cmd := &cobra.Command{
		Use:   "secret <name>...",
		Short: "Write Secrets as YAML to stdout, with the values as plain text (stringData)",
		Long: "Write the Secrets with these names as YAML to stdout, separated by ---.\n" +
			"Printable values are written as stringData (decoded from base64), binary values stay in data.\n" +
			"The fields the api-server sets (uid, resourceVersion, creationTimestamp, managedFields,\n" +
			"ownerReferences) and the last-applied-configuration annotation (a copy of the values) are\n" +
			"removed, so the output applies to any cluster (use kubectl apply --server-side: plain\n" +
			"kubectl apply stores the values in the last-applied annotation).\n" +
			"The namespace is --namespace, else the namespace of the kubeconfig context, else default.\n" +
			"The output contains the plaintext values: do not commit it to git unencrypted.",
		Example:      "  dumpall secret -n shop db-credentials\n  dumpall secret -n shop db-credentials > db-credentials.yaml",
		SilenceUsage: true,
		Args:         cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runSecret(kubeconfig, s, args, cmd.OutOrStdout())
		},
	}

	cmd.Flags().StringVarP(&s.namespace, "namespace", "n", "", "Namespace of the Secrets (default: the namespace of the kubeconfig context, else default)")
	cmd.Flags().BoolVar(&s.base64, "base64", false, "Keep all values base64-encoded in data, like kubectl get -o yaml")

	return cmd
}

func runSecret(kubeconfig *kubeconfigOptions, s secretOpts, names []string, out io.Writer) error {
	ctx := context.Background()

	namespace := s.namespace
	if namespace == "" {
		ns, _, err := kubeClientConfig(kubeconfig).Namespace()
		if err != nil {
			return fmt.Errorf("reading the namespace of the kubeconfig context: %w", err)
		}

		namespace = ns
	}

	config, err := restConfig(kubeconfig, true)
	if err != nil {
		return err
	}

	client, err := dynamic.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create dynamic client: %w", err)
	}

	var errs []error

	written := 0

	for _, name := range names {
		u, err := client.Resource(secretsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			errs = append(errs, fmt.Errorf("getting Secret %s/%s: %w", namespace, name, err))

			continue
		}

		obj := u.Object

		err = formatSecret(obj, s.base64)
		if err != nil {
			return fmt.Errorf("normalizing Secret %s/%s: %w", namespace, name, err)
		}

		if written > 0 {
			_, err = io.WriteString(out, "---\n")
			if err != nil {
				return fmt.Errorf("writing output: %w", err)
			}
		}

		err = normalize.Encode(out, obj)
		if err != nil {
			return fmt.Errorf("writing Secret %s/%s: %w", namespace, name, err)
		}

		written++
	}

	if len(errs) > 0 && written > 0 {
		fmt.Fprintf(os.Stderr, "Written %d of %d Secrets.\n", written, len(names))
	}

	return errors.Join(errs...)
}

// formatSecret cleans obj (see cleanSecret) and, unless keepBase64,
// writes its printable values as stringData.
func formatSecret(obj map[string]any, keepBase64 bool) error {
	cleanSecret(obj)

	err := (&normalize.Options{SecretsAsStringData: !keepBase64}).Normalize(obj)
	if err != nil {
		return fmt.Errorf("normalize: %w", err)
	}

	return nil
}

// cleanSecret removes what the api-server sets and the last-applied
// annotation, which holds a copy of the values. Unlike cleanForRestore, it
// keeps the token of a service-account-token Secret: it is what was asked
// for.
func cleanSecret(obj map[string]any) {
	metadata := objMetadata(obj)
	for _, field := range serverSetMetadata {
		delete(metadata, field)
	}

	stripLastApplied(obj)
}
