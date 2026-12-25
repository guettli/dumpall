package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gavv/cobradoc"
	"github.com/guettli/kubenorm/normalize"
	"github.com/hexops/gotextdiff"
	"github.com/hexops/gotextdiff/myers"
	"github.com/hexops/gotextdiff/span"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	yaml "sigs.k8s.io/yaml/goyaml.v3"
)

const (
	clusterNamespace       = normalize.ClusterNamespace
	redactionMarkerValue   = normalize.RedactionMarker
	toolNameForUsageOutput = "dumpall"
	dumpMetaFileName       = "_dumpall_meta.yaml"

	kindNamespace = "Namespace"
	kindSecret    = "Secret"

	appsV1 = "apps/v1"

	fieldMetadata   = "metadata"
	fieldSpec       = "spec"
	kindClusterRole = "ClusterRole"
	groupRBAC       = "rbac.authorization.k8s.io"
)

var toSkip = map[string][]string{
	appsV1:                   {"replicasets"},
	"coordination.k8s.io/v1": {"leases"},
	"events.k8s.io/v1":       {"events"},
	"v1":                     {"events", "componentstatuses"},
}

// labelSelectors restricts the listing of a resource type. The endpointslice
// controllers generate EndpointSlices from Services and Endpoints (runtime
// state); hand-written ones, for a Service without selector, are desired state.
// The same holds for Endpoints: the endpoints controller generates them for
// Services with a selector and labels them since Kubernetes 1.33. Older
// clusters don't set the label, see generatedEndpointsFilter.
const (
	resourceEndpointSlices = "endpointslices"
	resourceEndpoints      = "endpoints"
)

var labelSelectors = map[string]string{
	resourceEndpointSlices: "endpointslice.kubernetes.io/managed-by notin " +
		"(endpointslice-controller.k8s.io,endpointslicemirroring-controller.k8s.io)",
	resourceEndpoints: "endpoints.kubernetes.io/managed-by!=endpoint-controller",
}

type dumpMeta struct {
	DumpedAt    time.Time `yaml:"dumpedAt"`
	ClusterHost string    `yaml:"clusterHost"`
	// SealedSecretsCert: the fingerprint of the certificate the Secrets were
	// sealed with (--sealed-secrets-cert), empty if not sealed.
	SealedSecretsCert string `yaml:"sealedSecretsCert,omitempty"`
	// Unlisted: the resource types that could not be listed (see
	// unlistedType), so the dump lacks their resources.
	Unlisted []string `yaml:"unlisted,omitempty"`
	// Backup: the dump was made with --backup (complete, Secrets
	// encrypted), see dumpall render.
	Backup bool `yaml:"backup,omitempty"`
	// DumpallVersion: the version of dumpall that wrote the dump.
	DumpallVersion string `yaml:"dumpallVersion,omitempty"`
	// Context: the kubeconfig context, empty if the kubeconfig has none.
	Context string `yaml:"context,omitempty"`
	// ServerVersion: the Kubernetes version of the api-server, empty if
	// the api-server did not tell.
	ServerVersion string `yaml:"serverVersion,omitempty"`
	// Flags: the flags that select or change what the dump contains, as
	// given on the command line (see recordedFlags).
	Flags map[string]string `yaml:"flags,omitempty"`
	// ResourceCount: the number of resources written, nil for a dump of an
	// older dumpall; Resources: per kind of the cluster resource (Kind.group,
	// Kind for the core group; a Secret written as SealedSecret is a Secret).
	ResourceCount *int           `yaml:"resourceCount,omitempty"`
	Resources     map[string]int `yaml:"resources,omitempty"`
}

type options struct {
	// norm caches the normalize options once the CRDs of the cluster are
	// known, see loadCRDs.
	norm      *normalize.Options
	outputDir string
	quiet     bool
	// strict: fail if a resource type could not be listed, except those
	// matching allowUnlisted; unlisted collects them (see reportUnlisted).
	strict        bool
	allowUnlisted []string
	unlisted      []unlistedType
	// unlistedInOtherSide: diff, the types the local dump could not list
	// (from its _dumpall_meta.yaml); the cluster side skips them.
	unlistedInOtherSide []string
	dumpSecrets         bool
	// backup: --backup, a complete dump for restore (see applyBackupPreset).
	backup              bool
	secretsAsStringData bool
	sopsRecipients      []string
	// sealedSecretsCert / sealedSecretsController: where the Sealed Secrets
	// certificate comes from; sealer is loaded from it (see loadSealer).
	sealedSecretsCert       string
	sealedSecretsController string
	sealer                  *sealer
	// sealedKeys: the controller's private keys, to unseal for a diff.
	sealedKeys []string
	// skipSealedSecretOwned: skip Secrets the controller created from a
	// SealedSecret (see ownedBySealedSecret).
	skipSealedSecretOwned bool
	// sealedSecretNames: namespace/name of the SealedSecrets in the cluster
	// (with skipSealedSecretOwned, see listSealedSecretNames).
	sealedSecretNames map[string]struct{}
	// skipSecrets: skip Secrets read from files, like the api-server side
	// skips them without --dump-secrets (diff against the cluster).
	skipSecrets bool
	// skips counts the skipped resources in column skipColumn (diff: the
	// summary per side); nil counts nothing.
	skips      *normalize.SkipCounts
	skipColumn int
	// clusterSide: diff of a dump directory against the api-server, the
	// options of the api-server side (see countUnlisted); nil otherwise.
	clusterSide *options
	// previousSecrets: the encrypted Secrets of the dump --clean-out-dir
	// removes, keyed by path relative to outputDir (see reuseEncryptedSecret).
	previousSecrets       map[string][]byte
	dumpManagedFields     bool
	cleanOutDir           bool
	overwriteOutdir       bool
	skipOwned             bool
	ignoreConfigUseCommon bool
	ignoreConfigFile      string
	readYamlFrom          string
	readResourceNamesFrom string
	namespacesCSV         string
	kindFilterCSV         string
	nameRegex             string
	skipNameGlob          string
	excludeNamespacesCSV  string
	// selector: --selector, a label selector; labelSelector is it parsed
	// (see finalizeOpts), nil without --selector.
	selector        string
	labelSelector   labels.Selector
	comment         string
	fileName        string
	dir             string
	namespaceFilter []string
	// unmatchedNamespaces are the --namespaces entries that matched no
	// resource read by readYAMLFrom.
	unmatchedNamespaces []string
	// deferNamespaceWarning: the caller warns about unmatchedNamespaces
	// (diff: only entries that match on neither side).
	deferNamespaceWarning bool
	kindFilter            []string
	// normCfg holds the rules from the common config, --ignore-config,
	// --skip-name-glob and --exclude-namespaces (see finalizeOpts).
	normCfg              *normalize.Config
	excludeFieldSelector string
	// listedKinds: the kinds a dump from the api-server lists; nil before
	// listing. unfilteredKinds: those listed without the fieldSelector of
	// --exclude-namespaces (see enqueueGVRItems). For countsSkip.
	listedKinds     *kindSet
	unfilteredKinds kindSet
	// announceContext prints the kubeconfig context even with quiet set
	// (diff is quiet by default but must not compare the wrong cluster
	// silently).
	announceContext    bool
	resourceNameFilter map[resourceNameKey]struct{}
	// kubeconfig holds --kubeconfig and --context. Nil means defaults
	// ($KUBECONFIG or ~/.kube/config, current-context).
	kubeconfig *kubeconfigOptions
	// flags: the flags recorded in _dumpall_meta.yaml (see recordedFlags).
	flags map[string]string
	// metricsFile: --metrics-file, see withMetrics.
	metricsFile string
	// includeRelated: --include-related; related collects the references
	// of the written resources while dumping (see writeRelated).
	includeRelated bool
	related        *relatedRefs
	// resourceCounts: the resources written per kind, for
	// _dumpall_meta.yaml (see consumeProcessingEvents).
	resourceCounts map[string]int
}

type resourceNameKey struct {
	Kind      string
	Namespace string
	Name      string
}

type resourceWriteJob struct {
	item         *unstructured.Unstructured
	isNamespaced bool
	sourceName   string
}

type gvrListJob struct {
	kind         string
	groupVersion string
	resourceName string
	gvr          schema.GroupVersionResource
	isNamespaced bool
}

type processingEvent struct {
	writtenFile string
	// kind of the written resource, see kindKey.
	kind       string
	logMessage string
	unlisted   *unlistedType
	err        error
}

type fileValue string

func (v *fileValue) String() string     { return string(*v) }
func (v *fileValue) Set(s string) error { *v = fileValue(s); return nil }
func (v *fileValue) Type() string       { return "file" }

type dirValue string

func (v *dirValue) String() string     { return string(*v) }
func (v *dirValue) Set(s string) error { *v = dirValue(s); return nil }
func (v *dirValue) Type() string       { return "dir" }

type pathValue string

func (v *pathValue) String() string     { return string(*v) }
func (v *pathValue) Set(s string) error { *v = pathValue(s); return nil }
func (v *pathValue) Type() string       { return "path" }

func main() {
	err := buildRootCmd().Execute()
	if err != nil {
		os.Exit(1)
	}
}

func buildRootCmd() *cobra.Command {
	kubeconfig := &kubeconfigOptions{}
	opts := &options{outputDir: "out", kubeconfig: kubeconfig}

	rootCmd := &cobra.Command{
		Use:   toolNameForUsageOutput,
		Short: "Dump all Kubernetes resources to YAML files",
		Long: `Read resources from the api-server and dump each resource to a file.

The normalization is done by kubenorm (https://github.com/guettli/kubenorm).
For YAML files on disk (helm output, Rendered Manifests Pattern, CI checks)
use kubenorm directly.`,
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withMetrics(opts, func() error {
				opts.readYamlFrom = strings.TrimSpace(opts.readYamlFrom)

				opts.dir = strings.TrimSpace(opts.dir)
				if opts.dir != "" {
					if opts.readYamlFrom != "" {
						return fmt.Errorf("--dir and --read-yaml-from are mutually exclusive")
					}

					opts.readYamlFrom = opts.dir
				}

				opts.fileName = strings.TrimSpace(opts.fileName)
				if opts.fileName != "" {
					if opts.readYamlFrom != "" {
						return fmt.Errorf("--file-name (-f) and --read-yaml-from are mutually exclusive")
					}

					opts.readYamlFrom = opts.fileName
				}

				if opts.readYamlFrom != "" {
					warnDeprecated("--read-yaml-from", "kubenorm norm")

					if opts.includeRelated {
						return errors.New("--include-related reads from the api-server, it does not work with --read-yaml-from")
					}
				}

				opts.readResourceNamesFrom = strings.TrimSpace(opts.readResourceNamesFrom)

				err := applyBackupPreset(cmd, opts)
				if err != nil {
					return err
				}

				if cmd.Flags().Changed("secrets-as-stringdata") && opts.secretsAsStringData && !opts.dumpSecrets {
					return errors.New("--secrets-as-stringdata requires --dump-secrets (-s)")
				}

				err = finalizeOpts(opts)
				if err != nil {
					return err
				}

				opts.flags = recordedFlags(cmd.Flags())

				if cmd.Flags().Changed("remove-out-dir") {
					fmt.Fprintln(deprecationOut, "Warning: --remove-out-dir (-r) is deprecated and will be removed. Use --clean-out-dir.")
				}

				// `--sops-age-recipient "$UNSET"` must not silently write plaintext.
				if cmd.Flags().Changed("sops-age-recipient") &&
					(len(opts.sopsRecipients) == 0 || slices.ContainsFunc(opts.sopsRecipients, func(r string) bool { return strings.TrimSpace(r) == "" })) {
					return errors.New("--sops-age-recipient: empty recipient")
				}

				if len(opts.sopsRecipients) > 0 {
					if !opts.dumpSecrets {
						return errors.New("--sops-age-recipient requires --dump-secrets (-s)")
					}

					// Fail on a bad recipient before talking to the api-server.
					_, err := encryptSecret([]byte("check: recipients\n"), opts.sopsRecipients)
					if err != nil {
						return fmt.Errorf("--sops-age-recipient: %w", err)
					}
				}

				err = setupSealing(cmd, opts)
				if err != nil {
					return err
				}

				if opts.backup && len(opts.sopsRecipients) == 0 && opts.sealer == nil {
					return errors.New("--backup: the Secrets must be encrypted, use --sops-age-recipient or --sealed-secrets-cert/--sealed-secrets-controller")
				}

				if opts.cleanOutDir {
					err := cleanOutDir(opts)
					if err != nil {
						return err
					}
				}

				if opts.dumpSecrets && len(opts.sopsRecipients) == 0 && opts.sealer == nil {
					warnIfInGitWorktree(opts.outputDir)
				}

				return runDump(opts)
			})
		},
	}

	rootCmd.Flags().VarP((*dirValue)(&opts.outputDir), "out-dir", "o", "Output directory (must not exist)")
	rootCmd.Flags().BoolVarP(&opts.quiet, "quiet", "q", false, "Quiet, suppress output")
	rootCmd.Flags().BoolVar(&opts.strict, "strict", false, "Exit with an error if a resource type could not be listed (missing RBAC, broken aggregated API, ...), after writing the dump. Without --strict a warning is printed")
	rootCmd.Flags().StringSliceVar(&opts.allowUnlisted, "allow-unlisted", nil, allowUnlistedHelp)
	rootCmd.Flags().BoolVarP(&opts.dumpSecrets, "dump-secrets", "s", false, "Dump secrets (disabled by default)")
	rootCmd.Flags().BoolVar(&opts.backup, "backup", false, "A dump to restore from (see 'dumpall render'): implies --dump-secrets and --strict, requires --sops-age-recipient or --sealed-secrets-cert/--sealed-secrets-controller, and refuses --ignore-config, --ignore-config-use-common and --skip-owned")
	rootCmd.Flags().BoolVar(&opts.secretsAsStringData, "secrets-as-stringdata", true, "With --dump-secrets (-s): write printable secret values as stringData (decoded from base64), so they are easy to read and edit; binary values stay in data. Use --secrets-as-stringdata=false to keep everything base64-encoded in data")
	rootCmd.Flags().StringSliceVar(&opts.sopsRecipients, "sops-age-recipient", nil, "With --dump-secrets (-s): encrypt the values of Secrets (data, stringData) with SOPS for these age recipients (age1..., comma-separated or repeated). `sops decrypt` reads the files. With --clean-out-dir, unchanged Secrets keep their encrypted file, so git shows only real changes")
	rootCmd.Flags().StringVar(&opts.sealedSecretsCert, "sealed-secrets-cert", "", "With --dump-secrets (-s): write Secrets as SealedSecrets (https://github.com/bitnami-labs/sealed-secrets), sealed with this certificate (file or URL, like kubeseal --cert). The controller creates the Secrets; apply the dump with 'dumpall render'. Secrets created by a SealedSecret are skipped (the SealedSecret is their source). With --clean-out-dir, unchanged Secrets keep their sealed file")
	rootCmd.Flags().StringVar(&opts.sealedSecretsController, "sealed-secrets-controller", "", "Like --sealed-secrets-cert, but fetch the certificate from the controller through the api-server (namespace/name, e.g. kube-system/sealed-secrets-controller)")
	rootCmd.Flags().BoolVarP(&opts.dumpManagedFields, "dump-managed-fields", "m", false, "Dump managed fields (disabled by default)")
	rootCmd.Flags().BoolVar(&opts.cleanOutDir, "clean-out-dir", false, "Remove out-dir before dumping (only if it contains nothing but *.yaml files)")
	rootCmd.Flags().BoolVarP(&opts.cleanOutDir, "remove-out-dir", "r", false, "")
	_ = rootCmd.Flags().MarkHidden("remove-out-dir")
	rootCmd.Flags().BoolVarP(&opts.skipOwned, "skip-owned", "O", false, "Skip resources that have an owner reference, controlling or not (e.g., Pods owned by a ReplicaSet, RoleBindings of a Strimzi Kafka), or that Kubernetes autogenerates from other resources (e.g., aggregated ClusterRoles)")
	rootCmd.Flags().BoolVar(&opts.ignoreConfigUseCommon, "ignore-config-use-common", false, "Use the embedded common ignore config")
	rootCmd.Flags().Var((*fileValue)(&opts.ignoreConfigFile), "ignore-config", "Path to a YAML file with ignore rules")
	rootCmd.Flags().StringVarP(&opts.namespacesCSV, "namespaces", "n", "", "Comma-separated list of namespaces (or globs) to dump; _cluster selects cluster-scoped resources")
	rootCmd.Flags().StringVar(&opts.kindFilterCSV, "kind", "", "Comma-separated list of kind globs to dump (e.g. 'ConfigMap,Secret,Cluster*')")
	rootCmd.Flags().StringVarP(&opts.nameRegex, "name-regex", "x", "", "Only dump resources where metadata.name matches this regex")
	rootCmd.Flags().StringVar(&opts.skipNameGlob, "skip-name-glob", "", "Skip resources where metadata.name matches this glob (e.g. 'foo-*' skips names starting with 'foo-')")
	rootCmd.Flags().StringVarP(&opts.selector, "selector", "l", "", selectorHelp)
	rootCmd.Flags().BoolVar(&opts.includeRelated, "include-related", false, "Also dump the cluster-scoped resources the dumped resources need, although --namespaces, --kind, --name-regex or --selector do not select them: the Namespace objects, the CRDs of custom resources, the ClusterRoleBindings of their ServiceAccounts and the ClusterRoles of those and of RoleBindings, the StorageClasses and PersistentVolumes of PVCs, IngressClasses, PriorityClasses, RuntimeClasses, and the webhook configurations and APIServices backed by their Services. The exclude label, the ignore config and --skip-owned still apply")
	rootCmd.Flags().StringVar(&opts.excludeNamespacesCSV, "exclude-namespaces", "", "Comma-separated list of namespace globs to fully exclude (e.g. 'foo-*,test-*'). Drops the Namespace object plus all resources inside; uses fieldSelector to skip those namespaces api-server-side")
	rootCmd.Flags().Var((*pathValue)(&opts.readYamlFrom), "read-yaml-from", "Deprecated, use kubenorm norm. Read YAML manifests from a file or directory instead of connecting to the api-server.")
	rootCmd.Flags().Var((*pathValue)(&opts.readResourceNamesFrom), "read-resource-names-from", "Read resource identifiers (kind/namespace/name) from a YAML file or directory and dump only those resources. Useful to dump a specific subset of cluster resources from the api-server.")
	rootCmd.Flags().StringVar(&opts.metricsFile, "metrics-file", "", "Write the outcome of the run (success, duration, resources per kind) to this file in the Prometheus text format, for the textfile collector of the node-exporter (name it *.prom). Written also when the run fails. Must be outside the out-dir")
	rootCmd.Flags().StringVar(&opts.comment, "comment", "", "Additional comment line to add at the top of each output YAML file")
	rootCmd.Flags().StringVarP(&opts.fileName, "file-name", "f", "", "Alias for --read-yaml-from (hidden)")
	rootCmd.Flags().StringVar(&opts.dir, "dir", "", "Alias for --read-yaml-from (hidden)")
	_ = rootCmd.Flags().MarkHidden("file-name")
	_ = rootCmd.Flags().MarkHidden("dir")

	rootCmd.PersistentFlags().StringVar(&kubeconfig.path, "kubeconfig", "", "Path to the kubeconfig file (default: $KUBECONFIG or ~/.kube/config)")
	rootCmd.PersistentFlags().StringVar(&kubeconfig.context, "context", "", "The kubeconfig context to use (default: current-context)")

	rootCmd.AddCommand(buildDiffCmd(kubeconfig))
	rootCmd.AddCommand(buildCheckNormalizedCmd())
	rootCmd.AddCommand(buildTopChurnCmd(kubeconfig))
	rootCmd.AddCommand(buildRenderCmd())
	rootCmd.AddCommand(buildRestoreCmd(kubeconfig))
	rootCmd.AddCommand(buildSecretCmd(kubeconfig))
	rootCmd.AddCommand(buildShowCommonIgnoreConfigCmd())
	rootCmd.AddCommand(buildVersionCmd())
	rootCmd.AddCommand(buildGendocsCmd())

	return rootCmd
}

func buildShowCommonIgnoreConfigCmd() *cobra.Command {
	return &cobra.Command{
		Use:          "show-common-ignore-config",
		Short:        "Print the embedded common ignore config",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			_, err := os.Stdout.Write(normalize.CommonConfig())
			if err != nil {
				return fmt.Errorf("failed to write embedded common ignore config: %w", err)
			}

			return nil
		},
	}
}

func buildVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:          "version",
		Short:        "Print the version",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			fmt.Println(getBuildVersion())
			return nil
		},
	}
}

func buildGendocsCmd() *cobra.Command {
	return &cobra.Command{
		Use:          "gendocs",
		Short:        "Generate usage.md from the command tree",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			b := &bytes.Buffer{}

			err := cobradoc.WriteDocument(b, cmd.Root(), cobradoc.Markdown, cobradoc.Options{})
			if err != nil {
				return fmt.Errorf("generating docs: %w", err)
			}

			usageFile := "usage.md"

			err = os.WriteFile(usageFile, b.Bytes(), 0o600)
			if err != nil {
				return fmt.Errorf("writing %s: %w", usageFile, err)
			}

			fmt.Printf("Created %q\n", usageFile)

			return nil
		},
	}
}

func finalizeOpts(opts *options) error {
	err := validateAllowUnlisted(opts.allowUnlisted)
	if err != nil {
		return err
	}

	namespaceFilter, err := normalize.ParseNamespacesCSV(opts.namespacesCSV)
	if err != nil {
		return fmt.Errorf("parsing --namespaces: %w", err)
	}

	opts.namespaceFilter = namespaceFilter

	kindFilter, err := normalize.ParseKindsCSV(opts.kindFilterCSV)
	if err != nil {
		return fmt.Errorf("parsing --kind: %w", err)
	}

	opts.kindFilter = kindFilter

	opts.labelSelector = nil

	if strings.TrimSpace(opts.selector) != "" {
		opts.labelSelector, err = labels.Parse(opts.selector)
		if err != nil {
			return fmt.Errorf("parsing --selector: %w", err)
		}
	}

	_, err = normalize.ParseNameRegex(opts.nameRegex)
	if err != nil {
		return fmt.Errorf("parsing --name-regex: %w", err)
	}

	cfg, err := normalize.LoadConfig(opts.ignoreConfigUseCommon, opts.ignoreConfigFile)
	if err != nil {
		return fmt.Errorf("loading ignore config: %w", err)
	}

	err = cfg.AddSkipNameGlob(opts.skipNameGlob)
	if err != nil {
		return fmt.Errorf("parsing --skip-name-glob: %w", err)
	}

	err = cfg.AddExcludeNamespacesCSV(opts.excludeNamespacesCSV)
	if err != nil {
		return fmt.Errorf("parsing --exclude-namespaces: %w", err)
	}

	opts.normCfg = cfg

	return nil
}

// normOptions translates the dumpall flags into kubenorm options. It builds
// a fresh value on every call, so it is safe for concurrent writers.
func (o *options) normOptions() *normalize.Options {
	if o.norm != nil {
		return o.norm
	}

	// Errors were reported by finalizeOpts already.
	nameRegex, _ := normalize.ParseNameRegex(o.nameRegex)

	return &normalize.Options{
		Config:              o.normCfg,
		Namespaces:          o.namespaceFilter,
		Kinds:               o.kindFilter,
		NameRegex:           nameRegex,
		SkipOwned:           o.skipOwned,
		KeepManagedFields:   o.dumpManagedFields,
		RedactSecrets:       !o.dumpSecrets,
		SecretsAsStringData: o.dumpSecrets && o.secretsAsStringData,
	}
}

// kubeconfigOptions holds the global --kubeconfig and --context flags. They
// apply to every command that reads from the api-server. One instance per
// command tree (see buildRootCmd): a package-level variable would be shared
// by the commands tests build in parallel.
type kubeconfigOptions struct {
	path    string
	context string
}

// restConfig builds the client config from the kubeconfig (--kubeconfig,
// $KUBECONFIG or ~/.kube/config) and the selected context (--context or the
// current-context). A nil kc means no flags were given. If announce is set,
// it prints the context it uses to stderr, so reading the wrong cluster does
// not happen silently.
func restConfig(kc *kubeconfigOptions, announce bool) (*rest.Config, error) {
	if kc == nil {
		kc = &kubeconfigOptions{}
	}

	kubeconfig := kubeClientConfig(kc)

	config, err := kubeconfig.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get client config: %w", err)
	}

	if announce {
		announceContext(kc.context, kubeconfig, config.Host)
	}

	config.WarningHandlerWithContext = endpointsDeprecationFilter{next: rest.WarningLogger{}}

	return config, nil
}

// endpointsDeprecationFilter drops the deprecation warning of v1 Endpoints:
// dumpall lists them to keep hand-written ones (see generatedEndpointsFilter),
// so the warning would be printed on every dump. Other warnings are passed on.
type endpointsDeprecationFilter struct {
	next rest.WarningHandlerWithContext
}

func (f endpointsDeprecationFilter) HandleWarningHeaderWithContext(ctx context.Context, code int, agent string, text string) {
	if strings.HasPrefix(text, "v1 Endpoints is deprecated") {
		return
	}

	f.next.HandleWarningHeaderWithContext(ctx, code, agent, text)
}

// kubeClientConfig reads the kubeconfig (--kubeconfig, $KUBECONFIG or
// ~/.kube/config) with the selected context (--context or current-context).
// A nil kc means no flags were given.
func kubeClientConfig(kc *kubeconfigOptions) clientcmd.ClientConfig { //nolint:ireturn // clientcmd only offers the interface
	if kc == nil {
		kc = &kubeconfigOptions{}
	}

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	loadingRules.ExplicitPath = kc.path
	configOverrides := &clientcmd.ConfigOverrides{CurrentContext: kc.context}

	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides)
}

// contextName is the kubeconfig context dumpall reads from: --context or
// the current-context; empty if there is none.
func contextName(kc *kubeconfigOptions) string {
	if kc != nil && kc.context != "" {
		return kc.context
	}

	raw, err := kubeClientConfig(kc).RawConfig()
	if err != nil {
		return ""
	}

	return raw.CurrentContext
}

// announceContext prints the context and api-server dumpall reads from.
func announceContext(contextName string, kubeconfig clientcmd.ClientConfig, host string) {
	if contextName == "" {
		raw, err := kubeconfig.RawConfig()
		if err == nil {
			contextName = raw.CurrentContext
		}
	}

	if contextName == "" {
		fmt.Fprintf(os.Stderr, "Using api-server %s (no kubeconfig context)\n", host)
		return
	}

	fmt.Fprintf(os.Stderr, "Using context %q (api-server %s)\n", contextName, host)
}

func runDump(opts *options) error {
	_, err := os.Stat(opts.outputDir)
	if err == nil && !opts.overwriteOutdir {
		return fmt.Errorf("output directory %q already exists. Use --clean-out-dir to replace it", opts.outputDir)
	}

	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("failed to inspect output directory %q: %w", opts.outputDir, err)
	}

	if opts.readResourceNamesFrom != "" {
		filter, err := loadResourceNameFilter(opts.readResourceNamesFrom)
		if err != nil {
			return err
		}

		opts.resourceNameFilter = filter
	}

	if opts.readYamlFrom != "" {
		return readYAMLFrom(opts.readYamlFrom, opts)
	}

	config, err := restConfig(opts.kubeconfig, !opts.quiet || opts.announceContext)
	if err != nil {
		return err
	}

	// Disable client-side throttling. Modern api-servers can handle this,
	// and dumpall already bounds concurrency with worker pools.
	config.QPS = -1
	config.Burst = -1

	dynClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create dynamic client: %w", err)
	}

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create discovery client: %w", err)
	}

	// A broken aggregated API (e.g. metrics-server down) fails only its
	// group; the other groups are dumped.
	resourceList, err := discoveryClient.ServerPreferredResources()

	opts.unlisted, err = discoveryFailures(err, resourceList)
	if err != nil {
		return fmt.Errorf("failed to discover resources: %w", err)
	}

	if opts.skipSealedSecretOwned {
		opts.sealedSecretNames, err = listSealedSecretNames(dynClient)
		if err != nil {
			return err
		}
	}

	err = readFromAPIServer(dynClient, resourceList, opts)
	if err != nil {
		return err
	}

	sealedCert := ""
	if opts.sealer != nil {
		sealedCert = opts.sealer.fingerprint
	}

	// A dump that matches no resource creates no directory while writing.
	err = os.MkdirAll(opts.outputDir, opts.dirMode())
	if err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	serverVersion := ""

	info, err := discoveryClient.ServerVersion()
	if err == nil {
		serverVersion = info.GitVersion
	}

	err = writeDumpMeta(opts.outputDir, dumpMeta{
		ClusterHost:       config.Host,
		SealedSecretsCert: sealedCert,
		Unlisted:          unlistedNames(opts.unlisted),
		Backup:            opts.backup,
		DumpallVersion:    getBuildVersion(),
		Context:           contextName(opts.kubeconfig),
		ServerVersion:     serverVersion,
		Flags:             opts.flags,
		ResourceCount:     new(sumCounts(opts.resourceCounts)),
		Resources:         opts.resourceCounts,
	})
	if err != nil {
		return err
	}

	return reportUnlisted(os.Stderr, opts.unlisted, opts.allowUnlisted, opts.strict, opts.quiet)
}

var errDiffsFound = errors.New("differences found")

type diffOpts struct {
	readYamlFrom         string
	namespacesCSV        string
	kindFilterCSV        string
	nameRegex            string
	skipNameGlob         string
	excludeNamespacesCSV string
	selector             string
	ignoreConfigFile     string
	sealedKeys           []string
	dumpSecrets          bool
	skipOwned            bool
	quiet                bool
	noCommonIgnoreConfig bool
	// kubeconfig holds the persistent --kubeconfig and --context flags of
	// the root command. Nil means defaults.
	kubeconfig *kubeconfigOptions
	// summaryOut receives the summary of skipped resources; nil: stderr.
	summaryOut    io.Writer
	noSkipSummary bool
	// strict / allowUnlisted: like --strict and --allow-unlisted of the
	// dump, for the cluster side.
	strict        bool
	allowUnlisted []string
}

const (
	selectorHelp      = "Only dump resources whose labels match this label selector, like kubectl get -l (e.g. 'app=web,tier!=cache'). The api-server filters, so other resources are not transferred. Resources labeled " + excludeLabel + "=true are never dumped"
	diffSelectorHelp  = "Only compare resources whose labels match this label selector, like kubectl get -l (e.g. 'app=web'). The local dump is filtered by the labels in its files: select by labels the dump kept (the common config removes some, e.g. argocd.argoproj.io/instance, helm.sh/chart)"
	noSkipSummaryHelp = "Do not write the summary of skipped resources to stderr"
	diffStrictHelp    = "Exit with an error if a resource type could not be listed from the cluster (missing RBAC, broken aggregated API, ...), after printing the diff"
	allowUnlistedHelp = "With --strict: resource types that may fail to list, as RESOURCE.GROUP globs like in RBAC (e.g. 'objectstores.barmancloud.cnpg.io,*.metrics.k8s.io'); a group whose discovery failed is reported as *.GROUP"
)

func buildDiffCmd(kubeconfig *kubeconfigOptions) *cobra.Command {
	d := diffOpts{kubeconfig: kubeconfig}

	cmd := &cobra.Command{
		Use:          "diff <local-dump-dir>",
		Short:        "Diff the current cluster state against a local dump",
		Long:         "Diff the current cluster state against a local dump directory.\nBoth sides are normalized before comparing (common ignore config applied by default).\nIf filters dropped resources, a summary on stderr counts them per reason and kind,\nfor the old side (the local dump) and the new side (the cluster).\nThe cluster side shows \"-\" for resources dumpall does not list there\n(--kind, --exclude-namespaces, --selector, Secrets without --dump-secrets, skip rules of whole kinds).",
		SilenceUsage: true,
		Args:         cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			if d.readYamlFrom != "" {
				warnDeprecated("diff --read-yaml-from", "kubenorm diff")

				if d.strict {
					return errors.New("diff --strict checks the cluster side, it does not work with --read-yaml-from")
				}
			}

			return runDiffCore(d, args[0])
		},
	}

	cmd.Flags().StringVar(&d.readYamlFrom, "read-yaml-from", "", "Deprecated, use kubenorm diff. Read YAML from file/dir (source A) instead of connecting to cluster")
	cmd.Flags().StringVarP(&d.namespacesCSV, "namespaces", "n", "", "Comma-separated list of namespaces (or globs) to compare; _cluster selects cluster-scoped resources")
	cmd.Flags().StringVar(&d.kindFilterCSV, "kind", "", "Comma-separated list of kind globs to compare (e.g. 'ConfigMap,Secret')")
	cmd.Flags().StringVarP(&d.nameRegex, "name-regex", "x", "", "Only compare resources where metadata.name matches this regex")
	cmd.Flags().StringVar(&d.skipNameGlob, "skip-name-glob", "", "Skip resources where metadata.name matches this glob")
	cmd.Flags().StringVarP(&d.selector, "selector", "l", "", diffSelectorHelp)
	cmd.Flags().StringVar(&d.excludeNamespacesCSV, "exclude-namespaces", "", "Comma-separated list of namespace globs to exclude")
	cmd.Flags().Var((*fileValue)(&d.ignoreConfigFile), "ignore-config", "Path to a YAML file with ignore rules")
	cmd.Flags().BoolVar(&d.noCommonIgnoreConfig, "no-common-ignore-config", false, "Disable the embedded common ignore config (compare raw resources)")
	cmd.Flags().BoolVarP(&d.dumpSecrets, "dump-secrets", "s", false, "Include secret values in comparison")
	cmd.Flags().BoolVarP(&d.skipOwned, "skip-owned", "O", false, "Skip resources with an owner reference (controlling or not)")
	cmd.Flags().StringSliceVar(&d.sealedKeys, "sealed-secrets-key", nil, sealedKeyFlagHelp)
	cmd.Flags().BoolVarP(&d.quiet, "quiet", "q", true, "Suppress progress output")
	cmd.Flags().BoolVar(&d.noSkipSummary, "no-skip-summary", false, noSkipSummaryHelp)
	cmd.Flags().BoolVar(&d.strict, "strict", false, diffStrictHelp)
	cmd.Flags().StringSliceVar(&d.allowUnlisted, "allow-unlisted", nil, allowUnlistedHelp)

	return cmd
}

// runDiff parses raw flag args and delegates to runDiffCore.
// Kept for direct test calls (e.g. runDiff([]string{"--read-yaml-from", ...})).
// It does not parse --kubeconfig/--context: without --read-yaml-from it would
// read the cluster of the default kubeconfig. The diff subcommand uses
// buildDiffCmd, which honours those flags.
func runDiff(args []string) error {
	fs := pflag.NewFlagSet("diff", pflag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	var d diffOpts

	fs.StringVar(&d.readYamlFrom, "read-yaml-from", "", "Read YAML from file/dir (source A) instead of connecting to cluster")
	fs.StringVarP(&d.namespacesCSV, "namespaces", "n", "", "Comma-separated list of namespaces (or globs) to compare; _cluster selects cluster-scoped resources")
	fs.StringVar(&d.kindFilterCSV, "kind", "", "Comma-separated list of kind globs to compare (e.g. 'ConfigMap,Secret')")
	fs.StringVarP(&d.nameRegex, "name-regex", "x", "", "Only compare resources where metadata.name matches this regex")
	fs.StringVar(&d.skipNameGlob, "skip-name-glob", "", "Skip resources where metadata.name matches this glob")
	fs.StringVarP(&d.selector, "selector", "l", "", diffSelectorHelp)
	fs.StringVar(&d.excludeNamespacesCSV, "exclude-namespaces", "", "Comma-separated list of namespace globs to exclude")
	fs.Var((*fileValue)(&d.ignoreConfigFile), "ignore-config", "Path to a YAML file with ignore rules")
	fs.BoolVar(&d.noCommonIgnoreConfig, "no-common-ignore-config", false, "Disable the embedded common ignore config (compare raw resources)")
	fs.BoolVarP(&d.dumpSecrets, "dump-secrets", "s", false, "Include secret values in comparison")
	fs.BoolVarP(&d.skipOwned, "skip-owned", "O", false, "Skip resources with an owner reference (controlling or not)")
	fs.StringSliceVar(&d.sealedKeys, "sealed-secrets-key", nil, sealedKeyFlagHelp)
	fs.BoolVarP(&d.quiet, "quiet", "q", true, "Suppress progress output")
	fs.BoolVar(&d.noSkipSummary, "no-skip-summary", false, noSkipSummaryHelp)
	fs.BoolVar(&d.strict, "strict", false, diffStrictHelp)
	fs.StringSliceVar(&d.allowUnlisted, "allow-unlisted", nil, allowUnlistedHelp)

	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: %s diff [flags] <local-dump-dir>\n\nDiff the current cluster state against a local dump directory.\nBoth sides are normalized before comparing (common ignore config applied by default).\n\nFlags:\n", toolNameForUsageOutput)
		fs.PrintDefaults()
	}

	err := fs.Parse(args)
	if err != nil {
		return fmt.Errorf("parsing flags: %w", err)
	}

	if len(fs.Args()) != 1 {
		fs.Usage()
		return fmt.Errorf("diff requires exactly one positional argument: the local dump directory")
	}

	return runDiffCore(d, fs.Args()[0])
}

func runDiffCore(d diffOpts, localDumpDir string) error {
	if d.dumpSecrets {
		fmt.Fprintln(warnOut, "Warning: --dump-secrets: the diff shows secret values in plaintext. Don't run it where the output gets logged (CI).")
	}

	tempA, removeA, err := makeTempDir("dumpall-diff-a-*")
	if err != nil {
		return err
	}

	defer removeA()

	tempB, removeB, err := makeTempDir("dumpall-diff-b-*")
	if err != nil {
		return err
	}

	defer removeB()

	labelA := "cluster"
	if d.readYamlFrom != "" {
		labelA = d.readYamlFrom
	}

	// A dump with SealedSecrets skipped the Secrets owned by a SealedSecret.
	skipSealedSecretOwned := dumpHasSealedSecrets(localDumpDir) || dumpHasSealedSecrets(d.readYamlFrom)

	meta, metaErr := readDumpMeta(localDumpDir)
	if metaErr == nil && meta.SealedSecretsCert != "" {
		skipSealedSecretOwned = true
	}

	buildOpts := func(outputDir, readFrom string) *options {
		return &options{
			outputDir:             outputDir,
			readYamlFrom:          strings.TrimSpace(readFrom),
			namespacesCSV:         d.namespacesCSV,
			kindFilterCSV:         d.kindFilterCSV,
			nameRegex:             d.nameRegex,
			skipNameGlob:          d.skipNameGlob,
			excludeNamespacesCSV:  d.excludeNamespacesCSV,
			selector:              d.selector,
			ignoreConfigFile:      d.ignoreConfigFile,
			dumpSecrets:           d.dumpSecrets,
			secretsAsStringData:   true,
			skipOwned:             d.skipOwned,
			skipSealedSecretOwned: skipSealedSecretOwned,
			sealedKeys:            d.sealedKeys,
			ignoreConfigUseCommon: !d.noCommonIgnoreConfig,
			quiet:                 d.quiet,
			allowUnlisted:         d.allowUnlisted,
			overwriteOutdir:       true,
			announceContext:       true,
			kubeconfig:            d.kubeconfig,
		}
	}

	// The local dump (B) is the old side, the cluster (A) the new one, like
	// in the diff output.
	skips := normalize.NewSkipCounts("old", "new")

	optsA := buildOpts(tempA, d.readYamlFrom)
	optsA.deferNamespaceWarning = true
	optsA.skips, optsA.skipColumn = skips, 1

	// Types the local dump could not list are no additions on the cluster.
	if metaErr == nil && d.readYamlFrom == "" {
		optsA.unlistedInOtherSide = meta.Unlisted
	}

	err = finalizeOpts(optsA)
	if err != nil {
		return fmt.Errorf("configuring source A: %w", err)
	}

	err = runDump(optsA)
	if err != nil {
		return fmt.Errorf("normalizing %s: %w", labelA, err)
	}

	optsB := buildOpts(tempB, localDumpDir)
	optsB.deferNamespaceWarning = true
	optsB.skips, optsB.skipColumn = skips, 0
	// Without --dump-secrets the cluster side has no Secrets at all.
	optsB.skipSecrets = d.readYamlFrom == "" && !d.dumpSecrets

	if d.readYamlFrom == "" {
		optsB.clusterSide = optsA

		skips.SetUncountedNote("not listed on that side (from the cluster, or when the local dump was taken), so not counted")
	}

	err = finalizeOpts(optsB)
	if err != nil {
		return fmt.Errorf("configuring source B: %w", err)
	}

	err = runDump(optsB)
	if err != nil {
		return fmt.Errorf("normalizing %s: %w", localDumpDir, err)
	}

	// The cluster side checked --namespaces already; with two dump
	// directories warn about entries that match on neither side.
	if optsA.readYamlFrom != "" {
		var unmatched []string

		for _, pattern := range optsA.unmatchedNamespaces {
			if slices.Contains(optsB.unmatchedNamespaces, pattern) {
				unmatched = append(unmatched, pattern)
			}
		}

		warnUnmatchedNamespaces(unmatched)
	}

	compareErr := compareDirs(tempA, labelA, tempB, localDumpDir, strings.TrimSpace(d.readYamlFrom))

	// stderr, after the diff: stdout stays the diff.
	summaryOut := d.summaryOut
	if summaryOut == nil {
		summaryOut = os.Stderr
	}

	// The cluster side printed the unlisted types already (runDump).
	strictErr := strictError(optsA.unlisted, d.allowUnlisted, d.strict)

	if d.noSkipSummary {
		return errors.Join(compareErr, strictErr)
	}

	err = skips.WriteSummary(summaryOut)
	if err != nil {
		return errors.Join(compareErr, strictErr, fmt.Errorf("diff: %w", err))
	}

	return errors.Join(compareErr, strictErr)
}

type checkNormalizedOpts struct {
	namespacesCSV        string
	kindFilterCSV        string
	nameRegex            string
	skipNameGlob         string
	excludeNamespacesCSV string
	ignoreConfigFile     string
	dumpSecrets          bool
	skipOwned            bool
	quiet                bool
	noCommonIgnoreConfig bool
}

func buildCheckNormalizedCmd() *cobra.Command {
	var c checkNormalizedOpts

	cmd := &cobra.Command{
		Use:          "check-normalized <yaml-file-or-dir>",
		Short:        "Deprecated, use kubenorm norm --check",
		Long:         "Deprecated, use kubenorm norm --check (" + kubenormURL + ").\n\nCheck whether a YAML file or directory is already normalized.\nExits 0 if already normalized, 1 if normalization would change it.",
		SilenceUsage: true,
		Args:         cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			warnDeprecated("check-normalized", "kubenorm norm --check")

			return runCheckNormalizedCore(c, args[0])
		},
	}

	cmd.Flags().StringVarP(&c.namespacesCSV, "namespaces", "n", "", "Comma-separated list of namespaces (or globs) to filter; _cluster selects cluster-scoped resources")
	cmd.Flags().StringVar(&c.kindFilterCSV, "kind", "", "Comma-separated list of kind globs to filter (e.g. 'ConfigMap,Secret')")
	cmd.Flags().StringVarP(&c.nameRegex, "name-regex", "x", "", "Only check resources where metadata.name matches this regex")
	cmd.Flags().StringVar(&c.skipNameGlob, "skip-name-glob", "", "Skip resources where metadata.name matches this glob")
	cmd.Flags().StringVar(&c.excludeNamespacesCSV, "exclude-namespaces", "", "Comma-separated list of namespace globs to exclude")
	cmd.Flags().Var((*fileValue)(&c.ignoreConfigFile), "ignore-config", "Path to a YAML file with additional ignore rules")
	cmd.Flags().BoolVar(&c.noCommonIgnoreConfig, "no-common-ignore-config", false, "Disable the embedded common ignore config")
	cmd.Flags().BoolVarP(&c.dumpSecrets, "dump-secrets", "s", false, "Include secret values")
	cmd.Flags().BoolVarP(&c.skipOwned, "skip-owned", "O", false, "Skip resources with an owner reference (controlling or not)")
	cmd.Flags().BoolVarP(&c.quiet, "quiet", "q", true, "Suppress progress output")

	return cmd
}

const kubenormURL = "https://github.com/guettli/kubenorm"

// deprecationOut receives deprecation warnings; tests replace it.
var deprecationOut io.Writer = os.Stderr

// warnDeprecated tells the user that a feature moved to kubenorm. It is
// printed even with --quiet: the feature will be removed.
// cleanOutDir removes the out-dir for --clean-out-dir. With
// --sops-age-recipient it keeps the encrypted Secrets in memory first, see
// reuseEncryptedSecret.
func cleanOutDir(opts *options) error {
	err := checkRemovable(opts.outputDir)
	if err != nil {
		return err
	}

	if len(opts.sopsRecipients) > 0 || opts.sealer != nil {
		opts.previousSecrets, err = readPreviousSecrets(opts.outputDir)
		if err != nil {
			return err
		}
	}

	err = os.RemoveAll(opts.outputDir)
	if err != nil {
		return fmt.Errorf("failed to remove out-dir %s: %w", opts.outputDir, err)
	}

	return nil
}

// checkRemovable makes sure that dir looks like a dump: only directories
// and *.yaml files. A typo like "--clean-out-dir -o ~" must not delete a
// home directory.
func checkRemovable(dir string) error {
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() || (d.Type().IsRegular() && filepath.Ext(path) == ".yaml") {
			return nil
		}

		return fmt.Errorf("refusing to remove it, %s is not a YAML file written by dumpall", path)
	})
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	return fmt.Errorf("--clean-out-dir %s: %w", dir, err)
}

func warnDeprecated(feature, replacement string) {
	fmt.Fprintf(deprecationOut, "Warning: %s is deprecated and will be removed. Use %s (%s).\n",
		feature, replacement, kubenormURL)
}

func runCheckNormalizedCore(c checkNormalizedOpts, inputPath string) error {
	if c.dumpSecrets {
		fmt.Fprintln(warnOut, "Warning: --dump-secrets: the diff may show secret values in plaintext. Don't run it where the output gets logged (CI).")
	}

	// tempRaw: restructured without any ignore rules (the "before" side)
	tempRaw, removeRaw, err := makeTempDir("dumpall-raw-*")
	if err != nil {
		return err
	}

	defer removeRaw()

	// tempNorm: restructured with ignore rules applied (the "after" side)
	tempNorm, removeNorm, err := makeTempDir("dumpall-norm-*")
	if err != nil {
		return err
	}

	defer removeNorm()

	buildOpts := func(outputDir string, useCommon bool, customConfig string) *options {
		return &options{
			outputDir:             outputDir,
			readYamlFrom:          strings.TrimSpace(inputPath),
			namespacesCSV:         c.namespacesCSV,
			kindFilterCSV:         c.kindFilterCSV,
			nameRegex:             c.nameRegex,
			skipNameGlob:          c.skipNameGlob,
			excludeNamespacesCSV:  c.excludeNamespacesCSV,
			ignoreConfigFile:      customConfig,
			dumpSecrets:           c.dumpSecrets,
			skipOwned:             c.skipOwned,
			ignoreConfigUseCommon: useCommon,
			quiet:                 c.quiet,
			overwriteOutdir:       true,
		}
	}

	optsRaw := buildOpts(tempRaw, false, "")

	err = finalizeOpts(optsRaw)
	if err != nil {
		return fmt.Errorf("configuring raw pass: %w", err)
	}

	err = runDump(optsRaw)
	if err != nil {
		return fmt.Errorf("reading %s: %w", inputPath, err)
	}

	optsNorm := buildOpts(tempNorm, !c.noCommonIgnoreConfig, c.ignoreConfigFile)

	err = finalizeOpts(optsNorm)
	if err != nil {
		return fmt.Errorf("configuring normalized pass: %w", err)
	}

	err = runDump(optsNorm)
	if err != nil {
		return fmt.Errorf("normalizing %s: %w", inputPath, err)
	}

	// raw = old (---), normalized = new (+++) so removed fields show as - lines
	return compareDirs(tempNorm, "normalized", tempRaw, inputPath, "")
}

// compareDirs diffs two normalized dump directories using gotextdiff.
// sourceA is the original source path for side A (empty when dumped from cluster).
// When sourceA is set, a copy-pasteable "diff fileA fileB" line is printed; otherwise
// only the relative path is printed (cluster files don't persist on disk).
func compareDirs(dirA, labelA, dirB, labelB, sourceA string) error {
	filesA, err := findYAMLFiles(dirA)
	if err != nil {
		return err
	}

	filesB, err := findYAMLFiles(dirB)
	if err != nil {
		return err
	}

	relToAbsA := make(map[string]string, len(filesA))

	for _, f := range filesA {
		rel, err := filepath.Rel(dirA, f)
		if err != nil {
			return fmt.Errorf("calculating relative path: %w", err)
		}

		relToAbsA[rel] = f
	}

	relToAbsB := make(map[string]string, len(filesB))

	for _, f := range filesB {
		rel, err := filepath.Rel(dirB, f)
		if err != nil {
			return fmt.Errorf("calculating relative path: %w", err)
		}

		relToAbsB[rel] = f
	}

	allRels := make(map[string]struct{}, len(relToAbsA)+len(relToAbsB))

	for rel := range relToAbsA {
		allRels[rel] = struct{}{}
	}

	for rel := range relToAbsB {
		allRels[rel] = struct{}{}
	}

	sortedRels := make([]string, 0, len(allRels))

	for rel := range allRels {
		sortedRels = append(sortedRels, rel)
	}

	sort.Strings(sortedRels)

	hasDiffs := false

	for _, rel := range sortedRels {
		absA, inA := relToAbsA[rel]
		absB, inB := relToAbsB[rel]

		switch {
		case inA && !inB:
			// File exists in cluster (new) but not in local (old): new file.
			fmt.Printf("new in %s: %s\n", labelA, rel)

			hasDiffs = true
		case !inA && inB:
			// File exists in local (old) but not in cluster (new): deleted file.
			fmt.Printf("deleted from %s: %s\n", labelA, rel)

			hasDiffs = true
		default:
			contentA, err := os.ReadFile(absA)
			if err != nil {
				return fmt.Errorf("failed to read %s: %w", absA, err)
			}

			contentB, err := os.ReadFile(absB)
			if err != nil {
				return fmt.Errorf("failed to read %s: %w", absB, err)
			}

			// local (B) is old/from (---), cluster (A) is new/to (+++).
			strOld := string(contentB)
			strNew := string(contentA)

			if strOld != strNew {
				hasDiffs = true

				if sourceA != "" {
					fmt.Printf("\ndiff %s %s\n", filepath.Join(labelB, rel), filepath.Join(sourceA, rel))
				} else {
					fmt.Printf("\n%s\n", rel)
				}

				edits := myers.ComputeEdits(span.URIFromPath(absB), strOld, strNew)
				diff := fmt.Sprint(gotextdiff.ToUnified(filepath.Join(labelB, rel), filepath.Join(labelA, rel), strOld, edits))
				fmt.Print(diff)
			}
		}
	}

	if hasDiffs {
		return errDiffsFound
	}

	return nil
}

// readYAMLFrom reads a YAML file or directory and processes all resources
// at once, like kubenorm norm: CRDs in the input are known (quantity fields,
// scope) and SOPS-encrypted documents are dropped.
func readYAMLFrom(path string, opts *options) error {
	path, cleanup, err := decryptDumpFiles(path, opts.dumpSecrets, opts.sealedKeys)
	if err != nil {
		return err
	}

	defer cleanup()

	resources, err := normalize.ReadPaths([]string{path}, nil)
	if err != nil {
		return fmt.Errorf("--read-yaml-from: %w", err)
	}

	// --namespaces is checked against all resources read, before any
	// filter: a namespace whose resources were all dropped (--selector,
	// Secrets) is no misspelled namespace.
	unfiltered := slices.Clone(resources)

	// Before Process: the common ignore config drops ownerReferences.
	resources = slices.DeleteFunc(resources, func(r normalize.Resource) bool {
		u := r.Unstructured()

		switch {
		case opts.clusterSide != nil && generatedByKubernetes(u):
			// The cluster side never writes them: drop them here too, so they
			// are no "deleted" difference.
			skip := normalize.Skip{Reason: skipReasonGenerated}
			opts.countSkip(skip, u)

			if opts.skips != nil {
				opts.skips.MarkUncounted(opts.clusterSide.skipColumn, skip, u)
			}
		case labelSkip(u, opts).Reason != "":
			// Before Process: the ignore config may remove labels the
			// api-server side selected by. In the order of the api-server
			// side (enqueueGVRItems): labels before SealedSecrets.
			skip := labelSkip(u, opts)
			opts.countSkip(skip, u)
			opts.countUnlisted(skip, u, r.Namespaced())
		case opts.skipSealedSecretOwned && createdBySealedSecret(u, opts.sealedSecretNames):
			skip := normalize.Skip{Reason: skipReasonSealedSecret}
			opts.countSkip(skip, u)
			opts.countUnlisted(skip, u, r.Namespaced())
		case opts.skipSecrets && u.GetKind() == kindSecret && u.GetAPIVersion() == "v1":
			skip := normalize.Skip{Reason: skipReasonNoSecrets}
			opts.countSkip(skip, u)
			opts.countUnlisted(skip, u, r.Namespaced())
		case opts.clusterSide != nil && unlistedCovers(opts.clusterSide.unlisted, u):
			// Not "deleted from cluster": the cluster side could not list it.
			skip := normalize.Skip{Reason: skipReasonUnlisted}
			opts.countSkip(skip, u)
			opts.countUnlisted(skip, u, r.Namespaced())
		default:
			return false
		}

		return true
	})

	input := resources
	normOpts := opts.normOptions()

	resources, skipped, err := normOpts.ProcessSkipped(input)
	if err != nil {
		return fmt.Errorf("--read-yaml-from: %w", err)
	}

	if opts.skips != nil {
		opts.skips.AddSkipped(opts.skipColumn, skipped)

		for i := range skipped {
			opts.countUnlisted(skipped[i].Skip, skipped[i].Resource.Unstructured(), skipped[i].Resource.Namespaced())
		}
	}

	// A dump from the api-server checks --namespaces against the cluster
	// (validateNamespaceFilter); a dump read from files warns about
	// entries that match nothing, for example a misspelled namespace.
	opts.unmatchedNamespaces = normOpts.UnmatchedNamespaces(unfiltered)
	if !opts.deferNamespaceWarning {
		warnUnmatchedNamespaces(opts.unmatchedNamespaces)
	}

	writeJobs, events, writerDone, writerCount := startWriteWorkers(opts)
	producerDone := make(chan struct{}, 1)

	go func() {
		defer func() {
			producerDone <- struct{}{}
		}()

		// writeYAML normalizes again; normalizing is idempotent.
		for _, r := range resources {
			u := r.Unstructured()
			if shouldProcessItem(u, r.Namespaced(), opts) {
				writeJobs <- resourceWriteJob{item: u, isNamespaced: r.Namespaced(), sourceName: r.Source}
			}
		}
	}()

	closeEventsWhenDone(producerDone, 1, writerDone, writerCount, writeJobs, events)

	return finalizeProcessing(events, opts)
}

func findYAMLFiles(dirPath string) ([]string, error) {
	info, err := os.Stat(dirPath)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect directory %s: %w", dirPath, err)
	}

	if !info.IsDir() {
		return nil, fmt.Errorf("input path %q is not a directory", dirPath)
	}

	yamlFiles := make([]string, 0)

	err = filepath.WalkDir(dirPath, func(currentPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if d.IsDir() {
			return nil
		}

		if !isYAMLFile(currentPath) {
			return nil
		}

		if filepath.Base(currentPath) == dumpMetaFileName {
			return nil
		}

		yamlFiles = append(yamlFiles, currentPath)

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to walk directory %s: %w", dirPath, err)
	}

	sort.Strings(yamlFiles)

	return yamlFiles, nil
}

func loadResourceNameFilter(fromPath string) (map[resourceNameKey]struct{}, error) {
	var filePaths []string

	info, err := os.Stat(fromPath)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect --read-resource-names-from path %q: %w", fromPath, err)
	}

	if info.IsDir() {
		filePaths, err = findYAMLFiles(fromPath)
		if err != nil {
			return nil, err
		}
	} else {
		filePaths = []string{fromPath}
	}

	filter := make(map[resourceNameKey]struct{})

	for _, filePath := range filePaths {
		data, err := os.ReadFile(filePath)
		if err != nil {
			return nil, fmt.Errorf("failed to read file %s: %w", filePath, err)
		}

		resources, err := normalize.ParseYAML(data, filePath)
		if err != nil {
			return nil, fmt.Errorf("parsing YAML: %w", err)
		}

		for _, r := range resources {
			u := r.Unstructured()

			ns := u.GetNamespace()
			if ns == "" {
				ns = clusterNamespace
			}

			filter[resourceNameKey{Kind: u.GetKind(), Namespace: ns, Name: u.GetName()}] = struct{}{}
		}
	}

	return filter, nil
}

func isYAMLFile(filePath string) bool {
	switch strings.ToLower(filepath.Ext(filePath)) {
	case ".yaml", ".yml":
		return true
	default:
		return false
	}
}

// warnUnmatchedNamespaces warns about --namespaces entries that match no
// resource of the input.
func warnUnmatchedNamespaces(unmatched []string) {
	for _, pattern := range unmatched {
		fmt.Fprintf(warnOut, "Warning: --namespaces: %q matches no resource of the input\n", pattern)
	}
}

func validateNamespaceFilter(client dynamic.Interface, opts *options) error {
	if len(opts.namespaceFilter) == 0 {
		return nil
	}

	list, err := client.Resource(namespacesGVR).List(context.TODO(), meta.ListOptions{})
	if err != nil {
		return fmt.Errorf("failed to list namespaces for --namespaces validation: %w", err)
	}

	existing := make(map[string]struct{}, len(list.Items))
	for i := range list.Items {
		existing[list.Items[i].GetName()] = struct{}{}
	}

	missing := make([]string, 0)

	for _, ns := range opts.namespaceFilter {
		if !namespacePatternMatches(ns, existing) {
			missing = append(missing, ns)
		}
	}

	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("--namespaces: no namespace in the cluster matches: %s", strings.Join(missing, ", "))
	}

	return nil
}

// namespacePatternMatches reports whether an entry of --namespaces selects
// something: one that matches _cluster (cluster-scoped resources) always
// does, others must match an existing namespace.
func namespacePatternMatches(pattern string, existing map[string]struct{}) bool {
	if matched, _ := path.Match(pattern, normalize.ClusterNamespace); matched {
		return true
	}

	if _, ok := existing[pattern]; ok {
		return true
	}

	for name := range existing {
		if matched, _ := path.Match(pattern, name); matched {
			return true
		}
	}

	return false
}

func validateKindFilterMatchesResources(kindFilter []string, resourceList []*meta.APIResourceList) error {
	if len(kindFilter) == 0 {
		return nil
	}

	for _, apiGroup := range resourceList {
		for _, resource := range apiGroup.APIResources {
			if listable(resource) && matchesAnyGlob(kindFilter, resource.Kind) {
				return nil
			}
		}
	}

	return fmt.Errorf("--kind: no listable resource types found matching: %s (use `kubectl api-resources` to list available kinds)", strings.Join(kindFilter, ", "))
}

var crdGVR = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}

// loadCRDs passes the CRDs of the cluster to kubenorm, so quantities in
// custom resources are canonicalized like in kubenorm norm. Without the
// permission to list CRDs the dump goes on without them.
func loadCRDs(client dynamic.Interface, opts *options) error {
	list, err := client.Resource(crdGVR).List(context.Background(), meta.ListOptions{})
	if apierrors.IsForbidden(err) {
		if !opts.quiet {
			fmt.Fprintln(os.Stderr, "Warning: cannot list CustomResourceDefinitions, quantities in custom resources stay as the api-server returns them")
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to list CustomResourceDefinitions: %w", err)
	}

	crds := make([]normalize.Resource, 0, len(list.Items))
	for _, item := range list.Items {
		crds = append(crds, normalize.Resource{Object: item.Object, Source: "api-server"})
	}

	opts.norm = opts.normOptions().WithCRDs(crds)

	return nil
}

// listable reports whether the api-server can list the resource. Some
// resources only support create (e.g. the ChallengePayload of a cert-manager
// DNS01 webhook, TokenReview); listing them fails on every dump. Discovery
// without verbs is listed anyway.
func listable(resource meta.APIResource) bool {
	return len(resource.Verbs) == 0 || slices.Contains(resource.Verbs, "list")
}

func readFromAPIServer(client dynamic.Interface, resourceList []*meta.APIResourceList, opts *options) error {
	err := resolveExcludeNamespaceFieldSelector(client, opts)
	if err != nil {
		return err
	}

	err = validateNamespaceFilter(client, opts)
	if err != nil {
		return err
	}

	err = validateKindFilterMatchesResources(opts.kindFilter, resourceList)
	if err != nil {
		return err
	}

	err = loadCRDs(client, opts)
	if err != nil {
		return err
	}

	sort.Slice(resourceList, func(i int, j int) bool {
		return resourceList[i].GroupVersion < resourceList[j].GroupVersion
	})

	if opts.includeRelated {
		opts.related = newRelatedRefs()
	}

	gvrJobs := make([]gvrListJob, 0)
	listed := &kindSet{}
	opts.listedKinds = listed

	for _, apiGroup := range resourceList {
		sort.Slice(apiGroup.APIResources, func(i int, j int) bool {
			return apiGroup.APIResources[i].Name < apiGroup.APIResources[j].Name
		})

		for _, resource := range apiGroup.APIResources {
			if !listable(resource) {
				continue
			}

			skipSlice := toSkip[apiGroup.GroupVersion]
			if slices.Contains(skipSlice, resource.Name) {
				continue
			}

			group := getGroup(apiGroup.GroupVersion)
			if !opts.listsKind(group, resource.Kind) {
				continue
			}

			listed.add(schema.GroupKind{Group: group, Kind: resource.Kind})

			gvrJobs = append(gvrJobs, gvrListJob{
				kind:         resource.Kind,
				groupVersion: apiGroup.GroupVersion,
				resourceName: resource.Name,
				gvr: schema.GroupVersionResource{
					Group:    group,
					Version:  getVersion(apiGroup.GroupVersion),
					Resource: resource.Name,
				},
				isNamespaced: resource.Namespaced,
			})
		}
	}

	writeJobs, events, writerDone, writerCount := startWriteWorkers(opts)
	listJobs := make(chan gvrListJob, boundedWorkerCount(len(gvrJobs))*2)
	listerWorkerCount := boundedWorkerCount(len(gvrJobs))
	producerDone := make(chan struct{}, listerWorkerCount)

	for range listerWorkerCount {
		go func() {
			defer func() {
				producerDone <- struct{}{}
			}()

			for job := range listJobs {
				err := enqueueGVRItems(client, job, opts, writeJobs)
				if err != nil {
					events <- processingEvent{
						unlisted: &unlistedType{
							name:  resourceTypeName(job.gvr.GroupResource()),
							group: job.gvr.Group,
							kind:  job.kind,
							err:   err,
						},
					}
				}
			}
		}()
	}

	go func() {
		for _, job := range gvrJobs {
			listJobs <- job
		}

		close(listJobs)
	}()

	closeEventsWhenDone(producerDone, listerWorkerCount, writerDone, writerCount, writeJobs, events)

	err = finalizeProcessing(events, opts)
	if err != nil || !opts.includeRelated {
		return err
	}

	return writeRelated(client, opts)
}

// listsKind tells whether a dump from the api-server lists resources of
// this kind at all (besides toSkip and listable).
func (o *options) listsKind(group, kind string) bool {
	switch {
	case o.normCfg.SkipsEveryResourceOf(group, kind):
		return false
	case !o.dumpSecrets && kind == kindSecret:
		return false
	case len(o.kindFilter) > 0 && !matchesAnyGlob(o.kindFilter, kind):
		return false
	}

	return true
}

// kindSet is a set of kinds, safe for concurrent use.
type kindSet struct {
	mu    sync.Mutex
	kinds map[schema.GroupKind]struct{}
}

func (s *kindSet) add(gk schema.GroupKind) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.kinds == nil {
		s.kinds = map[schema.GroupKind]struct{}{}
	}

	s.kinds[gk] = struct{}{}
}

func (s *kindSet) has(gk schema.GroupKind) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.kinds[gk]

	return ok
}

// countsSkip tells whether a dump from the api-server can count item,
// dropped for skip: it lists the kind (listedKinds, set by the dump), and
// the namespaces of --exclude-namespaces only where the api-server rejects
// the fieldSelector (unfilteredKinds). A resource in an excluded namespace
// that was dropped for another reason first (--skip-owned) has no
// excludeNamespaces reason: the row of that reason is counted elsewhere.
func (o *options) countsSkip(skip normalize.Skip, item *unstructured.Unstructured, isNamespaced bool) bool {
	gk := item.GroupVersionKind().GroupKind()

	if o.listedKinds != nil {
		if !o.listedKinds.has(gk) {
			return false
		}
	} else if !o.listsKind(gk.Group, gk.Kind) {
		return false
	}

	if skip.Reason == skipReasonSelector {
		// The api-server filters by --selector: a dump from it never sees
		// the resources the selector drops.
		return false
	}

	return !isNamespaced || !strings.HasPrefix(skip.Reason, "excludeNamespaces") || o.unfilteredKinds.has(gk)
}

// labelSelectorKinds maps the resources of labelSelectors to their kind.
var labelSelectorKinds = map[schema.GroupKind]string{
	{Group: "discovery.k8s.io", Kind: "EndpointSlice"}: resourceEndpointSlices,
	{Kind: "Endpoints"}: resourceEndpoints,
}

// labelSelectorParsed: labelSelectors parsed, for generatedByKubernetes.
var labelSelectorParsed = func() map[string]labels.Selector {
	parsed := make(map[string]labels.Selector, len(labelSelectors))

	for resource, selector := range labelSelectors {
		sel, err := labels.Parse(selector)
		if err != nil {
			// Constant input: TestLabelSelectorsParse covers it.
			sel = labels.SelectorFromSet(nil)
		}

		parsed[resource] = sel
	}

	return parsed
}()

// generatedByKubernetes tells whether a dump from the api-server never
// writes item, although it lists the kind: generated EndpointSlices and
// Endpoints (excluded by labelSelectors), those of the Service
// default/kubernetes, and leader election locks. Endpoints of a Service
// with selector on clusters before 1.33 have no label; they need the
// Services (generatedEndpointsFilter) and are not detected here.
func generatedByKubernetes(item *unstructured.Unstructured) bool {
	resource, ok := labelSelectorKinds[item.GroupVersionKind().GroupKind()]
	if !ok {
		return false
	}

	if isKubernetesService(item) {
		return true
	}

	if resource == resourceEndpoints {
		if _, ok := item.GetAnnotations()[leaderAnnotation]; ok {
			return true
		}
	}

	return !labelSelectorParsed[resource].Matches(labels.Set(item.GetLabels()))
}

// countUnlisted marks the counts of the cluster side (clusterSide) as not
// known for skipped items it cannot count, see countsSkip.
func (o *options) countUnlisted(skip normalize.Skip, item *unstructured.Unstructured, isNamespaced bool) {
	if o.skips != nil && o.clusterSide != nil && !o.clusterSide.countsSkip(skip, item, isNamespaced) {
		o.skips.MarkUncounted(o.clusterSide.skipColumn, skip, item)
	}
}

var namespacesGVR = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}

// resolveExcludeNamespaceFieldSelector resolves the configured globs against
// the live namespace list and stores a fieldSelector on opts so namespaced
// listings skip those namespaces api-server-side.
func resolveExcludeNamespaceFieldSelector(client dynamic.Interface, opts *options) error {
	excludeNamespaces := opts.normCfg.ExcludeNamespaces()
	if len(excludeNamespaces) == 0 {
		return nil
	}

	list, err := client.Resource(namespacesGVR).List(context.TODO(), meta.ListOptions{})
	if err != nil {
		return fmt.Errorf("failed to list namespaces for --exclude-namespaces resolution: %w", err)
	}

	excluded := make([]string, 0)

	for i := range list.Items {
		name := list.Items[i].GetName()
		for _, pattern := range excludeNamespaces {
			if matchGlob(pattern, name) {
				excluded = append(excluded, name)
				break
			}
		}
	}

	if len(excluded) == 0 {
		return nil
	}

	parts := make([]string, 0, len(excluded))

	for _, name := range excluded {
		parts = append(parts, fieldMetadata+".namespace!="+name)
	}

	opts.excludeFieldSelector = strings.Join(parts, ",")

	return nil
}

var (
	endpointsGVR = schema.GroupVersionResource{Version: "v1", Resource: resourceEndpoints}
	servicesGVR  = schema.GroupVersionResource{Version: "v1", Resource: "services"}

	endpointSlicesGR = schema.GroupResource{Group: "discovery.k8s.io", Resource: resourceEndpointSlices}

	// kubernetesService: the api-server reconciles the Endpoints and the
	// EndpointSlice of the Service default/kubernetes itself. The
	// EndpointSlice has no managed-by label, so labelSelectors keeps it.
	kubernetesService = types.NamespacedName{Namespace: "default", Name: "kubernetes"}
)

func isKubernetesService(item *unstructured.Unstructured) bool {
	return item.GetNamespace() == kubernetesService.Namespace && item.GetName() == kubernetesService.Name
}

// leaderAnnotation marks an Endpoints object that is used as a leader
// election lock (the resource lock before Leases), not for a Service.
const leaderAnnotation = "control-plane.alpha.kubernetes.io/leader"

// generatedEndpointsFilter returns a func that tells whether Endpoints are
// generated, i.e. runtime state that must not be dumped:
//   - the Endpoints of a Service with a selector (and not of type
//     ExternalName): the endpoints controller generates them. Since
//     Kubernetes 1.33 the label selector in labelSelectors already drops
//     them; this check covers older clusters.
//   - default/kubernetes: the api-server reconciles them.
//   - leader election locks (leaderAnnotation), like Leases.
//
// Endpoints of a Service without selector (for example an external database)
// are written by hand and kept. The EndpointSliceMirroring controller copies
// them to EndpointSlices, which labelSelectors drops, so without dumping the
// Endpoints they would be lost.
//
// Without the permission to list Services, only the label selector and the
// other rules apply; a warning is printed.
func generatedEndpointsFilter(client dynamic.Interface, fieldSelector string) (func(*unstructured.Unstructured) bool, error) {
	withSelector, err := servicesWithSelector(client, fieldSelector)
	if apierrors.IsForbidden(err) {
		fmt.Fprintf(warnOut, "Warning: Endpoints: cannot list Services (%v). "+
			"On clusters before Kubernetes 1.33 the Endpoints the endpoints controller generates are dumped, too.\n", err)

		withSelector, err = map[types.NamespacedName]bool{}, nil
	}

	if err != nil {
		return nil, err
	}

	return func(item *unstructured.Unstructured) bool {
		if isKubernetesService(item) {
			return true
		}

		if _, ok := item.GetAnnotations()[leaderAnnotation]; ok {
			return true
		}

		return withSelector[types.NamespacedName{Namespace: item.GetNamespace(), Name: item.GetName()}]
	}, nil
}

// servicesWithSelector returns the Services whose Endpoints the endpoints
// controller manages: those with a selector, except type ExternalName.
func servicesWithSelector(client dynamic.Interface, fieldSelector string) (map[types.NamespacedName]bool, error) {
	listOpts := meta.ListOptions{FieldSelector: fieldSelector}

	list, err := client.Resource(servicesGVR).List(context.TODO(), listOpts)
	if err != nil && fieldSelector != "" && apierrors.IsBadRequest(err) {
		listOpts.FieldSelector = ""
		list, err = client.Resource(servicesGVR).List(context.TODO(), listOpts)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to list services to find generated endpoints: %w", err)
	}

	withSelector := make(map[types.NamespacedName]bool)

	for i := range list.Items {
		obj := list.Items[i].Object
		selector, _, _ := unstructured.NestedMap(obj, "spec", "selector")
		serviceType, _, _ := unstructured.NestedString(obj, "spec", "type")

		if len(selector) > 0 && serviceType != "ExternalName" {
			withSelector[types.NamespacedName{Namespace: list.Items[i].GetNamespace(), Name: list.Items[i].GetName()}] = true
		}
	}

	return withSelector, nil
}

func enqueueGVRItems(client dynamic.Interface, job gvrListJob, opts *options, writeJobs chan<- resourceWriteJob) error {
	listOpts := meta.ListOptions{LabelSelector: joinLabelSelectors(labelSelectors[job.gvr.Resource], opts.selector)}
	if job.isNamespaced && opts.excludeFieldSelector != "" {
		listOpts.FieldSelector = opts.excludeFieldSelector
	}

	list, err := client.Resource(job.gvr).List(context.TODO(), listOpts)
	if err != nil && listOpts.FieldSelector != "" && apierrors.IsBadRequest(err) {
		// Some resources (podcertificaterequests) do not support the
		// metadata.namespace field selector. shouldProcessItem drops the
		// excluded namespaces client-side.
		listOpts.FieldSelector = ""
		list, err = client.Resource(job.gvr).List(context.TODO(), listOpts)

		opts.unfilteredKinds.add(schema.GroupKind{Group: job.gvr.Group, Kind: job.kind})
	}

	if err != nil {
		return fmt.Errorf("failed to list resources for %s: %w", job.gvr.Resource, err)
	}

	generated := func(*unstructured.Unstructured) bool { return false }

	switch {
	case job.gvr == endpointsGVR:
		generated, err = generatedEndpointsFilter(client, listOpts.FieldSelector)
		if err != nil {
			return err
		}
	case job.gvr.GroupResource() == endpointSlicesGR:
		generated = isKubernetesService
	}

	unlistedInOtherSide := slices.ContainsFunc(opts.unlistedInOtherSide, func(name string) bool {
		return name == resourceTypeName(job.gvr.GroupResource()) || name == "*."+job.gvr.Group
	})

	for i := range list.Items {
		item := list.Items[i]
		if generated(&item) {
			continue
		}

		// Before the other filters: the local dump has none of this type,
		// whatever the filters would say.
		if unlistedInOtherSide {
			skip := normalize.Skip{Reason: skipReasonUnlistedLocal}
			opts.countSkip(skip, &item)

			if opts.skips != nil {
				opts.skips.MarkUncounted(0, skip, &item)
			}

			continue
		}

		if skip := labelSkip(&item, opts); skip.Reason != "" {
			opts.countSkip(skip, &item)
			continue
		}

		if !shouldProcessItem(&item, job.isNamespaced, opts) {
			continue
		}

		writeJobs <- resourceWriteJob{
			item:         &item,
			isNamespaced: job.isNamespaced,
			sourceName:   fmt.Sprintf("%s %s", job.groupVersion, job.resourceName),
		}
	}

	return nil
}

func startWriteWorkers(opts *options) (chan resourceWriteJob, chan processingEvent, chan struct{}, int) {
	writerCount := defaultWorkerCount()
	writeJobs := make(chan resourceWriteJob, writerCount*2)
	events := make(chan processingEvent, writerCount*2)
	writerDone := make(chan struct{}, writerCount)

	for range writerCount {
		go func() {
			defer func() {
				writerDone <- struct{}{}
			}()

			for job := range writeJobs {
				// Before processUnstructured, which may change the object
				// (normalization, sealing).
				kind := kindKey(job.item)

				if opts.related != nil {
					opts.related.observe(job.item, job.isNamespaced)
				}

				filePath, err := processUnstructured(job.item, job.isNamespaced, opts)
				if err != nil {
					events <- processingEvent{
						err: fmt.Errorf("failed to process item %s from %s: %w", job.item.GetName(), job.sourceName, err),
					}

					continue
				}

				events <- processingEvent{
					writtenFile: filePath,
					kind:        kind,
				}
			}
		}()
	}

	return writeJobs, events, writerDone, writerCount
}

func closeEventsWhenDone(producerDone <-chan struct{}, producerCount int, writerDone <-chan struct{}, writerCount int, writeJobs chan resourceWriteJob, events chan processingEvent) {
	go func() {
		for range producerCount {
			<-producerDone
		}

		close(writeJobs)

		for range writerCount {
			<-writerDone
		}

		close(events)
	}()
}

func finalizeProcessing(events <-chan processingEvent, opts *options) error {
	fileCount, err := consumeProcessingEvents(events, opts)
	if err == nil && !opts.quiet {
		fmt.Printf("Total files written: %d\n", fileCount)
	}

	return err
}

func consumeProcessingEvents(events <-chan processingEvent, opts *options) (int64, error) {
	var (
		fileCount      int64
		firstErr       error
		credentialErrs []error
	)

	for event := range events {
		switch {
		case errors.Is(event.err, errPlaintextCredentials):
			// All of them, so one run lists every resource to fix.
			credentialErrs = append(credentialErrs, event.err)
		case event.err != nil:
			if firstErr == nil {
				firstErr = event.err
			}
		case event.unlisted != nil:
			opts.unlisted = append(opts.unlisted, *event.unlisted)
		case event.logMessage != "":
			fmt.Println(event.logMessage)
		case event.writtenFile != "":
			fileCount++

			if opts.resourceCounts == nil {
				opts.resourceCounts = map[string]int{}
			}

			opts.resourceCounts[event.kind]++

			if !opts.quiet {
				fmt.Printf("Written: %s\n", event.writtenFile)
			}
		}
	}

	if firstErr == nil && len(credentialErrs) > 0 {
		slices.SortFunc(credentialErrs, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })

		wayOut := "Move the values into a Secret, or drop the field (removeFields) or the resource (skipResources) with --ignore-config"
		if opts.backup {
			// --backup refuses --ignore-config: a restore needs everything.
			wayOut = "Move the values into a Secret"
		}

		firstErr = fmt.Errorf("%d resources hold credentials outside of a Secret: with --dump-secrets and SOPS or sealing only Secrets are encrypted, "+
			"so dumpall does not write them in plaintext. %s:\n%w", len(credentialErrs), wayOut, errors.Join(credentialErrs...))
	}

	return fileCount, firstErr
}

func defaultWorkerCount() int {
	return boundedWorkerCount(runtime.GOMAXPROCS(0))
}

func boundedWorkerCount(jobCount int) int {
	workerCount := max(runtime.GOMAXPROCS(0), 2)

	if jobCount > 0 && workerCount > jobCount {
		return jobCount
	}

	return workerCount
}

func processUnstructured(item *unstructured.Unstructured, isNamespaced bool, opts *options) (string, error) {
	filePath := filepath.Join(opts.outputDir, normalize.RelPath(item, isNamespaced))

	err := beginWrite()
	if err != nil {
		return "", err
	}

	defer writeGate.RUnlock()

	err = os.MkdirAll(filepath.Dir(filePath), opts.dirMode())
	if err != nil {
		return "", fmt.Errorf("failed to create directory %s: %w", filepath.Dir(filePath), err)
	}

	err = writeYAML(filePath, item.Object, opts)
	if err != nil {
		return "", err
	}

	return filePath, nil
}

// checkNoPlaintextCredentials fails if obj, which is not a Secret, holds
// credentials that kubenorm's --redact-secrets would hide (env values with
// a credential name, passwords in URLs, private keys, tokens, Helm release
// ConfigMaps). With SOPS or sealing only Secrets are encrypted: writing them
// would put plaintext on disk.
// errPlaintextCredentials: see checkNoPlaintextCredentials.
var errPlaintextCredentials = errors.New("credentials outside of a Secret")

func checkNoPlaintextCredentials(obj map[string]any) error {
	// Redact is cheap; Explain only to name the fields.
	if !normalize.Redact((&unstructured.Unstructured{Object: obj}).DeepCopy().Object) {
		return nil
	}

	copied := (&unstructured.Unstructured{Object: obj}).DeepCopy().Object

	explanations, err := (&normalize.Options{RedactSecrets: true}).Explain([]normalize.Resource{{Object: copied}})
	if err != nil {
		return fmt.Errorf("checking for credentials: %w", err)
	}

	var paths []string

	for _, explanation := range explanations {
		for _, change := range explanation.Changes {
			if change.Reason == "--redact-secrets" && change.Old != nil {
				paths = append(paths, change.Path)
			}
		}
	}

	if len(paths) == 0 {
		return nil
	}

	return fmt.Errorf("%w: %s", errPlaintextCredentials, strings.Join(paths, ", "))
}

func writeYAML(filePath string, obj map[string]any, opts *options) error {
	stripLastApplied(obj)

	encrypt := len(opts.sopsRecipients) > 0 && isCoreSecret(obj)
	seal := opts.sealer != nil && isCoreSecret(obj)

	// Before Normalize: the ignore config may remove resourceVersion.
	versionHeader := ""

	switch {
	case encrypt:
		versionHeader = secretVersionHeader(obj)
	case seal:
		versionHeader = opts.sealer.versionHeader(obj)
	}

	err := opts.normOptions().Normalize(obj)
	if err != nil {
		return fmt.Errorf("normalizing %s: %w", filePath, err)
	}

	if (len(opts.sopsRecipients) > 0 || opts.sealer != nil) && !isCoreSecret(obj) {
		err = checkNoPlaintextCredentials(obj)
		if err != nil {
			return fmt.Errorf("%s: %w", filePath, err)
		}
	}

	if seal {
		warnIfSealingKeys(obj)

		obj, err = opts.sealer.seal(obj)
		if err != nil {
			return fmt.Errorf("%s: %w", filePath, err)
		}
	}

	header := []string{"https://github.com/guettli/dumpall version: " + getBuildVersion()}
	if opts.comment != "" {
		header = append(header, opts.comment)
	}

	if versionHeader != "" {
		header = append(header, versionHeader)
	}

	var buf bytes.Buffer

	err = normalize.Encode(&buf, obj, header...)
	if err != nil {
		return fmt.Errorf("failed to encode YAML for %s: %w", filePath, err)
	}

	data := buf.Bytes()

	if encrypt {
		data, err = encryptSecret(data, opts.sopsRecipients)
		if err != nil {
			return fmt.Errorf("%s: %w", filePath, err)
		}
	}

	if encrypt || seal {
		rel, err := filepath.Rel(opts.outputDir, filePath)
		if err == nil && opts.readYamlFrom == "" {
			data = reuseEncryptedSecret(opts.previousSecrets[rel], data, versionHeader)
		}
	}

	// O_EXCL: the output directory starts empty, so an existing file means
	// two resources map to the same path ("a:b" and "a_b", or "A" and "a" on a
	// case-insensitive file system). Fail instead of overwriting one.
	file, err := os.OpenFile(filePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, opts.fileMode())
	if errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("%s already exists: two resources map to the same file", filePath)
	}

	if err != nil {
		return fmt.Errorf("failed to create file %s: %w", filePath, err)
	}

	defer file.Close()

	_, err = file.Write(data)
	if err != nil {
		return fmt.Errorf("failed to write YAML to file %s: %w", filePath, err)
	}

	return nil
}

func getBuildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}

	return info.Main.Version
}

func matchesAnyGlob(patterns []string, value string) bool {
	for _, pattern := range patterns {
		if matchGlob(pattern, value) {
			return true
		}
	}

	return false
}

func matchGlob(pattern string, value string) bool {
	matched, err := path.Match(pattern, value)
	if err != nil {
		return false
	}

	return matched
}

func getGroup(groupVersion string) string {
	parts := strings.Split(groupVersion, "/")
	if len(parts) > 1 {
		return parts[0]
	}

	return ""
}

func getVersion(groupVersion string) string {
	parts := strings.Split(groupVersion, "/")
	return parts[len(parts)-1]
}

// Skip reasons of dumpall, in addition to those of kubenorm.
const (
	skipReasonSealedSecret  = "Secret created from a SealedSecret"
	skipReasonNotListed     = "--read-resource-names-from: not listed"
	skipReasonGenerated     = "generated by Kubernetes, the cluster side does not list it"
	skipReasonNoSecrets     = "Secret, the cluster side has none without --dump-secrets" //nolint:gosec // a message, no credential
	skipReasonUnlisted      = "type could not be listed from the cluster"
	skipReasonUnlistedLocal = "type could not be listed when the local dump was taken"
	skipReasonSelector      = "--selector: labels do not match"
	skipReasonExcludeLabel  = "labeled " + excludeLabel + "=true"
)

// excludeLabel: a resource with this label set to "true" is never dumped,
// like velero.io/exclude-from-backup for Velero.
const excludeLabel = "dumpall.guettli.github.io/exclude"

// labelSkip tells whether item is dropped for its labels: excludeLabel, or
// not matching --selector. The zero Skip if it is kept. It must see the
// labels before normalization (the ignore config may remove some).
func labelSkip(item *unstructured.Unstructured, opts *options) normalize.Skip {
	itemLabels := item.GetLabels()

	// The selector first: the api-server never returns what it drops, so
	// both diff sides must file such a resource under the selector.
	if opts.labelSelector != nil && !opts.labelSelector.Matches(labels.Set(itemLabels)) {
		return normalize.Skip{Reason: skipReasonSelector}
	}

	if hasExcludeLabel(itemLabels) {
		return normalize.Skip{Reason: skipReasonExcludeLabel}
	}

	return normalize.Skip{}
}

// hasExcludeLabel tells whether labels hold excludeLabel set to "true".
func hasExcludeLabel(labels map[string]string) bool {
	return labels[excludeLabel] == valueTrue
}

// joinLabelSelectors combines label selectors (all must match), ignoring
// empty ones.
func joinLabelSelectors(selectors ...string) string {
	nonEmpty := make([]string, 0, len(selectors))

	for _, s := range selectors {
		if s = strings.TrimSpace(s); s != "" {
			nonEmpty = append(nonEmpty, s)
		}
	}

	return strings.Join(nonEmpty, ",")
}

func shouldProcessItem(item *unstructured.Unstructured, isNamespaced bool, opts *options) bool {
	skip := itemSkip(item, isNamespaced, opts)
	if skip.Reason == "" {
		return true
	}

	opts.countSkip(skip, item)

	return false
}

// itemSkip tells why shouldProcessItem drops the item; the zero Skip if it
// is kept.
func itemSkip(item *unstructured.Unstructured, isNamespaced bool, opts *options) normalize.Skip {
	if opts.skipSealedSecretOwned && createdBySealedSecret(item, opts.sealedSecretNames) {
		return normalize.Skip{Reason: skipReasonSealedSecret}
	}

	if opts.resourceNameFilter != nil {
		ns := item.GetNamespace()
		if !isNamespaced || ns == "" {
			ns = clusterNamespace
		}

		key := resourceNameKey{Kind: item.GetKind(), Namespace: ns, Name: item.GetName()}
		if _, ok := opts.resourceNameFilter[key]; !ok {
			return normalize.Skip{Reason: skipReasonNotListed}
		}
	}

	return opts.normOptions().SkipReason(item, isNamespaced)
}

// countSkip counts a skipped item for the summary of diff.
func (o *options) countSkip(skip normalize.Skip, item *unstructured.Unstructured) {
	if o.skips != nil {
		o.skips.Add(o.skipColumn, skip, item)
	}
}

func writeDumpMeta(outputDir string, m dumpMeta) error {
	m.DumpedAt = time.Now().UTC()

	data, err := yaml.Marshal(m)
	if err != nil {
		return fmt.Errorf("failed to marshal dump metadata: %w", err)
	}

	filePath := filepath.Join(outputDir, dumpMetaFileName)

	err = os.WriteFile(filePath, data, 0o600)
	if err != nil {
		return fmt.Errorf("failed to write dump metadata to %s: %w", filePath, err)
	}

	return nil
}

// unrecordedFlags do not change what a dump contains (or are recorded in
// their own field, like the context), so _dumpall_meta.yaml leaves them out.
// --kubeconfig is a local path.
var unrecordedFlags = []string{"out-dir", "quiet", "clean-out-dir", "remove-out-dir", "kubeconfig", "context", "metrics-file"}

// pathFlags take a local path or a URL: _dumpall_meta.yaml records only the
// file name or the host, so a dump in git shows no home directory or
// credentials of a URL. (--read-yaml-from writes no _dumpall_meta.yaml.)
var pathFlags = []string{"ignore-config", "read-resource-names-from", "sealed-secrets-cert"}

// recordedFlags returns the flags given on the command line, for
// _dumpall_meta.yaml: a dump tells how it was made.
func recordedFlags(flags *pflag.FlagSet) map[string]string {
	recorded := map[string]string{}

	flags.Visit(func(f *pflag.Flag) {
		if slices.Contains(unrecordedFlags, f.Name) {
			return
		}

		value := f.Value.String()
		if sv, ok := f.Value.(pflag.SliceValue); ok {
			value = strings.Join(sv.GetSlice(), ",")
		}

		if slices.Contains(pathFlags, f.Name) {
			value = redactPath(value)
		}

		recorded[f.Name] = value
	})

	if len(recorded) == 0 {
		return nil
	}

	return recorded
}

// redactPath shortens a local path to its file name and a URL to its host.
func redactPath(value string) string {
	u, err := url.Parse(value)
	if err == nil && u.Scheme != "" && u.Host != "" {
		return u.Scheme + "://" + u.Hostname() + "/..."
	}

	return filepath.Base(value)
}

// kindKey names the kind of item for the counts of _dumpall_meta.yaml:
// Kind.group like kubectl, Kind for the core group.
func kindKey(item *unstructured.Unstructured) string {
	gk := item.GroupVersionKind().GroupKind()
	if gk.Group == "" {
		return gk.Kind
	}

	return gk.Kind + "." + gk.Group
}

func sumCounts(counts map[string]int) int {
	total := 0
	for _, n := range counts {
		total += n
	}

	return total
}

func readDumpMeta(dumpDir string) (dumpMeta, error) {
	filePath := filepath.Join(dumpDir, dumpMetaFileName)

	data, err := os.ReadFile(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return dumpMeta{}, fmt.Errorf("%q does not contain %s — was it created with a recent version of dumpall?", dumpDir, dumpMetaFileName)
		}

		return dumpMeta{}, fmt.Errorf("failed to read dump metadata from %s: %w", filePath, err)
	}

	var m dumpMeta

	err = yaml.Unmarshal(data, &m)
	if err != nil {
		return dumpMeta{}, fmt.Errorf("failed to parse dump metadata from %s: %w", filePath, err)
	}

	return m, nil
}

type topChurnEntry struct {
	RelPath     string
	GenA        int64
	GenB        int64
	Delta       int64
	RatePerHour float64
}

func buildTopChurnCmd(kubeconfig *kubeconfigOptions) *cobra.Command {
	var (
		dumpWaitDump  string
		namespacesCSV string
		kindFilterCSV string
		removeDumps   bool
	)

	cmd := &cobra.Command{
		Use:          "top-churn [<dump-a> <dump-b>]",
		Short:        "Show resources with the highest generation increase rate between two dumps",
		Long:         "Compare two dump directories and list resources sorted by generation increase per hour.\nBoth dumps must have been created from the same cluster.\n\nWith --dump-wait-dump the command takes both dumps itself, waits between them, then compares.\nThe dump directories are kept on disk unless --remove is given.\nUse --namespaces and --kind to limit the scope of the automatic dumps (both accept comma-separated values).",
		SilenceUsage: true,
		Args:         cobra.RangeArgs(0, 2),
		RunE: func(_ *cobra.Command, args []string) error {
			if dumpWaitDump != "" {
				if len(args) != 0 {
					return fmt.Errorf("--dump-wait-dump takes no positional arguments")
				}

				wait, err := time.ParseDuration(dumpWaitDump)
				if err != nil {
					return fmt.Errorf("invalid duration %q: %w", dumpWaitDump, err)
				}

				return runTopChurnWithDumps(kubeconfig, wait, namespacesCSV, kindFilterCSV, removeDumps)
			}

			if len(args) != 2 {
				return fmt.Errorf("provide two dump directories or use --dump-wait-dump")
			}

			return runTopChurn(args[0], args[1])
		},
	}

	cmd.Flags().StringVar(&dumpWaitDump, "dump-wait-dump", "", "Take two dumps with a wait between them, then compare (default wait: 7m)")
	cmd.Flag("dump-wait-dump").NoOptDefVal = "7m"
	cmd.Flags().BoolVar(&removeDumps, "remove", false, "Remove the dump directories after comparison (for --dump-wait-dump)")
	cmd.Flags().StringVarP(&namespacesCSV, "namespaces", "n", "", "Comma-separated list of namespaces (or globs) to dump (for --dump-wait-dump); _cluster selects cluster-scoped resources")
	cmd.Flags().StringVar(&kindFilterCSV, "kind", "", "Comma-separated list of kind globs to dump (for --dump-wait-dump, e.g. 'Deployment,StatefulSet')")

	return cmd
}

func runTopChurnWithDumps(kubeconfig *kubeconfigOptions, wait time.Duration, namespacesCSV, kindFilterCSV string, removeDumps bool) error {
	dirA, err := os.MkdirTemp("", "dumpall-churn-a-*")
	if err != nil {
		return fmt.Errorf("failed to create temp dir: %w", err)
	}

	dirB, err := os.MkdirTemp("", "dumpall-churn-b-*")
	if err != nil {
		return fmt.Errorf("failed to create temp dir: %w", err)
	}

	if removeDumps {
		defer os.RemoveAll(dirA)
		defer os.RemoveAll(dirB)
	}

	buildDumpOpts := func(outputDir string) *options {
		return &options{
			outputDir:       outputDir,
			namespacesCSV:   namespacesCSV,
			kindFilterCSV:   kindFilterCSV,
			quiet:           true,
			overwriteOutdir: true,
			kubeconfig:      kubeconfig,
		}
	}

	optsA := buildDumpOpts(dirA)

	err = finalizeOpts(optsA)
	if err != nil {
		return fmt.Errorf("configuring first dump: %w", err)
	}

	fmt.Printf("Taking first dump into %s...\n", dirA)

	err = runDump(optsA)
	if err != nil {
		return fmt.Errorf("first dump failed: %w", err)
	}

	fmt.Printf("Waiting %s...\n", wait)
	time.Sleep(wait)

	optsB := buildDumpOpts(dirB)

	err = finalizeOpts(optsB)
	if err != nil {
		return fmt.Errorf("configuring second dump: %w", err)
	}

	fmt.Printf("Taking second dump into %s...\n", dirB)

	err = runDump(optsB)
	if err != nil {
		return fmt.Errorf("second dump failed: %w", err)
	}

	return runTopChurn(dirA, dirB)
}

// noteUnlisted tells that a dump lacks types; in top-churn they only change
// the "Only in" counts.
func noteUnlisted(name string, m dumpMeta) {
	if len(m.Unlisted) > 0 {
		fmt.Fprintf(os.Stderr, "Note: dump %s lacks resource types that could not be listed: %s\n",
			name, strings.Join(m.Unlisted, ", "))
	}
}

func runTopChurn(dumpA, dumpB string) error {
	metaA, err := readDumpMeta(dumpA)
	if err != nil {
		return fmt.Errorf("dump A: %w", err)
	}

	metaB, err := readDumpMeta(dumpB)
	if err != nil {
		return fmt.Errorf("dump B: %w", err)
	}

	if metaA.ClusterHost != metaB.ClusterHost {
		return fmt.Errorf("dumps are from different clusters: %q vs %q", metaA.ClusterHost, metaB.ClusterHost)
	}

	noteUnlisted("A", metaA)
	noteUnlisted("B", metaB)

	timeDelta := metaB.DumpedAt.Sub(metaA.DumpedAt)
	if timeDelta <= 0 {
		return fmt.Errorf("dump A (%s) is not earlier than dump B (%s); swap the arguments",
			metaA.DumpedAt.Format(time.RFC3339), metaB.DumpedAt.Format(time.RFC3339))
	}

	hours := timeDelta.Hours()

	filesA, err := findYAMLFiles(dumpA)
	if err != nil {
		return err
	}

	filesB, err := findYAMLFiles(dumpB)
	if err != nil {
		return err
	}

	relToAbsA := make(map[string]string, len(filesA))

	for _, f := range filesA {
		rel, err := filepath.Rel(dumpA, f)
		if err != nil {
			return fmt.Errorf("calculating relative path: %w", err)
		}

		relToAbsA[rel] = f
	}

	relToAbsB := make(map[string]string, len(filesB))

	for _, f := range filesB {
		rel, err := filepath.Rel(dumpB, f)
		if err != nil {
			return fmt.Errorf("calculating relative path: %w", err)
		}

		relToAbsB[rel] = f
	}

	var (
		entries      []topChurnEntry
		sameGenCount int
		anyGenFound  bool
		onlyInACount int
		onlyInBCount int
	)

	for rel := range relToAbsA {
		if _, inB := relToAbsB[rel]; !inB {
			onlyInACount++
		}
	}

	for rel := range relToAbsB {
		if _, inA := relToAbsA[rel]; !inA {
			onlyInBCount++
		}
	}

	for rel, absA := range relToAbsA {
		absB, ok := relToAbsB[rel]
		if !ok {
			continue
		}

		genA, err := readGeneration(absA)
		if err != nil {
			return err
		}

		genB, err := readGeneration(absB)
		if err != nil {
			return err
		}

		if genA != 0 || genB != 0 {
			anyGenFound = true
		}

		if genA == 0 && genB == 0 {
			continue
		}

		delta := genB - genA
		if delta <= 0 {
			sameGenCount++

			continue
		}

		entries = append(entries, topChurnEntry{
			RelPath:     strings.TrimSuffix(rel, ".yaml"),
			GenA:        genA,
			GenB:        genB,
			Delta:       delta,
			RatePerHour: float64(delta) / hours,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].RatePerHour > entries[j].RatePerHour
	})

	fmt.Printf("Dump A: %s  (%s)\n", dumpA, metaA.DumpedAt.Format(time.RFC3339))
	fmt.Printf("Dump B: %s  (%s)\n", dumpB, metaB.DumpedAt.Format(time.RFC3339))
	fmt.Printf("Cluster: %s\n", metaA.ClusterHost)
	fmt.Printf("Time delta: %s\n", timeDelta.Round(time.Second))
	fmt.Printf("Only in A: %d  Only in B: %d  Unchanged generation: %d\n\n", onlyInACount, onlyInBCount, sameGenCount)

	if len(entries) == 0 {
		fmt.Println("No generation increases found.")

		if !anyGenFound {
			fmt.Println("Hint: ensure both dumps were created without --ignore-config-use-common (which strips metadata.generation).")
		}

		return nil
	}

	maxLen := len("RESOURCE")

	for _, e := range entries {
		if len(e.RelPath) > maxLen {
			maxLen = len(e.RelPath)
		}
	}

	fmt.Printf("%-*s  %8s  %8s  %8s  %10s\n", maxLen, "RESOURCE", "GEN_A", "GEN_B", "DELTA", "RATE/h")

	for _, e := range entries {
		fmt.Printf("%-*s  %8d  %8d  %8d  %10.2f\n", maxLen, e.RelPath, e.GenA, e.GenB, e.Delta, e.RatePerHour)
	}

	return nil
}

func readGeneration(filePath string) (int64, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return 0, fmt.Errorf("failed to read %s: %w", filePath, err)
	}

	var obj struct {
		Metadata struct {
			Generation int64 `yaml:"generation"`
		} `yaml:"metadata"`
	}

	err = yaml.Unmarshal(data, &obj)
	if err != nil {
		return 0, fmt.Errorf("failed to parse YAML in %s: %w", filePath, err)
	}

	return obj.Metadata.Generation, nil
}
