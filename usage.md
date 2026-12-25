# Dumpall Manual

Read resources from the api-server and dump each resource to a file.

The normalization is done by kubenorm (https://github.com/guettli/kubenorm).
For YAML files on disk (helm output, Rendered Manifests Pattern, CI checks)
use kubenorm directly.

```text
dumpall [command] [global flags] [command flags]
```

### Global Flags

```text
      --context string      The kubeconfig context to use (default: current-context)
      --kubeconfig string   Path to the kubeconfig file (default: $KUBECONFIG or ~/.kube/config)
```

### Commands
- [dumpall check-normalized](#dumpall-check-normalized)
- [dumpall completion](#dumpall-completion)
- [dumpall completion bash](#dumpall-completion-bash)
- [dumpall completion fish](#dumpall-completion-fish)
- [dumpall completion help](#dumpall-completion-help)
- [dumpall completion powershell](#dumpall-completion-powershell)
- [dumpall completion zsh](#dumpall-completion-zsh)
- [dumpall diff](#dumpall-diff)
- [dumpall gendocs](#dumpall-gendocs)
- [dumpall help](#dumpall-help)
- [dumpall render](#dumpall-render)
- [dumpall restore](#dumpall-restore)
- [dumpall secret](#dumpall-secret)
- [dumpall show-common-ignore-config](#dumpall-show-common-ignore-config)
- [dumpall top-churn](#dumpall-top-churn)
- [dumpall version](#dumpall-version)


# Commands

## `dumpall check-normalized`

Deprecated, use kubenorm norm --check (https://github.com/guettli/kubenorm).

Check whether a YAML file or directory is already normalized.
Exits 0 if already normalized, 1 if normalization would change it.

```text
dumpall check-normalized <yaml-file-or-dir> [flags]
```

### Command Flags

```text
  -s, --dump-secrets[=true|false]              Include secret values
      --exclude-namespaces string              Comma-separated list of namespace globs to exclude
  -h, --help[=true|false]                      help for check-normalized
      --ignore-config file                     Path to a YAML file with additional ignore rules
      --kind string                            Comma-separated list of kind globs to filter (e.g. 'ConfigMap,Secret')
  -x, --name-regex string                      Only check resources where metadata.name matches this regex
  -n, --namespaces string                      Comma-separated list of namespaces (or globs) to filter; _cluster selects cluster-scoped resources
      --no-common-ignore-config[=true|false]   Disable the embedded common ignore config
  -q, --quiet[=true|false]                     Suppress progress output (default true)
      --skip-name-glob string                  Skip resources where metadata.name matches this glob
  -O, --skip-owned[=true|false]                Skip resources with an owner reference (controlling or not)
```

## `dumpall completion`

Generate the autocompletion script for dumpall for the specified shell.
See each sub-command's help for details on how to use the generated script.


```text
dumpall completion [flags]
```

### Command Flags

```text
  -h, --help[=true|false]   help for completion
```

## `dumpall completion bash`

Generate the autocompletion script for the bash shell.

This script depends on the 'bash-completion' package.
If it is not installed already, you can install it via your OS's package manager.

To load completions in your current shell session:

	source <(dumpall completion bash)

To load completions for every new session, execute once:

#### Linux:

	dumpall completion bash > /etc/bash_completion.d/dumpall

#### macOS:

	dumpall completion bash > $(brew --prefix)/etc/bash_completion.d/dumpall

You will need to start a new shell for this setup to take effect.


```text
dumpall completion bash
```

### Command Flags

```text
  -h, --help[=true|false]              help for bash
      --no-descriptions[=true|false]   disable completion descriptions
```

## `dumpall completion fish`

Generate the autocompletion script for the fish shell.

To load completions in your current shell session:

	dumpall completion fish | source

To load completions for every new session, execute once:

	dumpall completion fish > ~/.config/fish/completions/dumpall.fish

You will need to start a new shell for this setup to take effect.


```text
dumpall completion fish [flags]
```

### Command Flags

```text
  -h, --help[=true|false]              help for fish
      --no-descriptions[=true|false]   disable completion descriptions
```

## `dumpall completion help`

Help provides help for any command in the application.
Simply type completion help [path to command] for full details.

```text
dumpall completion help [command] [flags]
```

### Command Flags

```text
  -h, --help[=true|false]   help for help
```

## `dumpall completion powershell`

Generate the autocompletion script for powershell.

To load completions in your current shell session:

	dumpall completion powershell | Out-String | Invoke-Expression

To load completions for every new session, add the output of the above command
to your powershell profile.


```text
dumpall completion powershell [flags]
```

### Command Flags

```text
  -h, --help[=true|false]              help for powershell
      --no-descriptions[=true|false]   disable completion descriptions
```

## `dumpall completion zsh`

Generate the autocompletion script for the zsh shell.

If shell completion is not already enabled in your environment you will need
to enable it.  You can execute the following once:

	echo "autoload -U compinit; compinit" >> ~/.zshrc

To load completions in your current shell session:

	source <(dumpall completion zsh)

To load completions for every new session, execute once:

#### Linux:

	dumpall completion zsh > "${fpath[1]}/_dumpall"

#### macOS:

	dumpall completion zsh > $(brew --prefix)/share/zsh/site-functions/_dumpall

You will need to start a new shell for this setup to take effect.


```text
dumpall completion zsh [flags]
```

### Command Flags

```text
  -h, --help[=true|false]              help for zsh
      --no-descriptions[=true|false]   disable completion descriptions
```

## `dumpall diff`

Diff the current cluster state against a local dump directory.
Both sides are normalized before comparing (common ignore config applied by default).
If filters dropped resources, a summary on stderr counts them per reason and kind,
for the old side (the local dump) and the new side (the cluster).
The cluster side shows "-" for resources dumpall does not list there
(--kind, --exclude-namespaces, --selector, Secrets without --dump-secrets, skip rules of whole kinds).

```text
dumpall diff <local-dump-dir> [flags]
```

### Command Flags

```text
      --allow-unlisted strings                 With --strict: resource types that may fail to list, as RESOURCE.GROUP globs like in RBAC (e.g. 'objectstores.barmancloud.cnpg.io,*.metrics.k8s.io'); a group whose discovery failed is reported as *.GROUP
  -s, --dump-secrets[=true|false]              Include secret values in comparison
      --exclude-namespaces string              Comma-separated list of namespace globs to exclude
  -h, --help[=true|false]                      help for diff
      --ignore-config file                     Path to a YAML file with ignore rules
      --kind string                            Comma-separated list of kind globs to compare (e.g. 'ConfigMap,Secret')
  -x, --name-regex string                      Only compare resources where metadata.name matches this regex
  -n, --namespaces string                      Comma-separated list of namespaces (or globs) to compare; _cluster selects cluster-scoped resources
      --no-common-ignore-config[=true|false]   Disable the embedded common ignore config (compare raw resources)
      --no-skip-summary[=true|false]           Do not write the summary of skipped resources to stderr
  -q, --quiet[=true|false]                     Suppress progress output (default true)
      --read-yaml-from string                  Deprecated, use kubenorm diff. Read YAML from file/dir (source A) instead of connecting to cluster
      --sealed-secrets-key strings             Private key(s) of the Sealed Secrets controller (PEM, or the key Secrets as YAML: 'kubectl get secret -n kube-system -l sealedsecrets.bitnami.com/sealed-secrets-key -o yaml'), to compare the values of SealedSecrets written by --sealed-secrets-cert. Needed with --dump-secrets (-s)
  -l, --selector string                        Only compare resources whose labels match this label selector, like kubectl get -l (e.g. 'app=web'). The local dump is filtered by the labels in its files: select by labels the dump kept (the common config removes some, e.g. argocd.argoproj.io/instance, helm.sh/chart)
      --skip-name-glob string                  Skip resources where metadata.name matches this glob
  -O, --skip-owned[=true|false]                Skip resources with an owner reference (controlling or not)
      --strict[=true|false]                    Exit with an error if a resource type could not be listed from the cluster (missing RBAC, broken aggregated API, ...), after printing the diff
```

## `dumpall gendocs`

Generate usage.md from the command tree

```text
dumpall gendocs [flags]
```

### Command Flags

```text
  -h, --help[=true|false]   help for gendocs
```

## `dumpall help`

Help provides help for any command in the application.
Simply type dumpall help [path to command] for full details.

```text
dumpall help [command] [flags]
```

### Command Flags

```text
  -h, --help[=true|false]   help for help
```

## `dumpall render`

Write the resources of a dump (best made with --backup) as one YAML stream to stdout,
ready for 'kubectl apply --server-side -f -':

- Secrets are decrypted (SOPS: age identities like the sops CLI reads them, e.g. SOPS_AGE_KEY_FILE).
  SealedSecrets stay SealedSecrets (the controller unseals them), unless --sealed-secrets-key is given.
- Resources are ordered: CRDs, Namespaces, cluster-scoped resources, ServiceAccounts, Secrets,
  ConfigMaps, RBAC, Services, ..., the rest, and last webhooks and APIServices.
- Fields the api-server sets are removed (uid, resourceVersion, status, ownerReferences, the
  clusterIP of Services, ...).
- Resources a controller creates (controlling owner reference) and resources Kubernetes creates
  itself (Nodes, bootstrap RBAC, kube-root-ca.crt, ...) are left out; stderr counts them.

Custom resources need their CRDs established, so restore in two steps:

  dumpall render --crds-only DIR | kubectl apply --server-side -f -
  kubectl wait --for condition=established crd --all
  dumpall render --skip-crds DIR | kubectl apply --server-side -f -

```text
dumpall render <dump-dir> [flags]
```

### Command Flags

```text
      --crds-only[=true|false]                Write only the CustomResourceDefinitions
  -h, --help[=true|false]                     help for render
      --include-distro-managed[=true|false]   Also restore what the distribution deploys itself (k3s Addons: coredns, metrics-server, local-path, ...; the Helm charts of k3s HelmCharts). Left out by default, the new cluster deploys its own version
      --include-gitops[=true|false]           Also restore what Flux or Argo CD manage (labels kustomize.toolkit.fluxcd.io/name, helm.toolkit.fluxcd.io/name, annotation argocd.argoproj.io/tracking-id) and the Helm releases of Flux HelmReleases. Left out by default, GitOps applies them again from Git; their Namespaces and CRDs are restored in any case
      --namespace-mapping strings             Restore namespaces under another name, OLD:NEW (comma-separated or repeated), like velero restore --namespace-mappings. Changes the namespace of the resources, the Namespace objects, and the namespaces that bindings, PersistentVolumes, webhooks and APIServices refer to; not namespaces inside strings (DNS names in env values or ConfigMaps)
  -n, --namespaces string                     Render only the resources of these namespaces of the dump (comma-separated, globs); _cluster selects the cluster-scoped resources (CRDs, ClusterRoles, ...). A Namespace object counts as its namespace
      --sealed-secrets-key strings            Private key(s) of the Sealed Secrets controller (PEM, or the key Secrets as YAML): write SealedSecrets of the dump as Secrets
      --skip-crds[=true|false]                Write everything but the CustomResourceDefinitions
  -v, --verbose[=true|false]                  List the resources that were left out, not only their count
```

## `dumpall restore`

Restore the resources of a dump (best made with --backup) into the cluster of the current
context. It selects, decrypts, cleans and orders the resources like 'dumpall render'.

Resources that already exist are not changed (--existing=skip): identical ones are reported
as unchanged, others as differing. ServiceAccounts are merged (server-side apply, no force),
like Velero does. --existing=update updates namespaced resources with server-side apply
(field manager dumpall-restore, conflicts are reported, not forced); cluster-scoped
resources are kept (CRDs are updated with --update-crds). --existing=fail stops before
writing anything if a resource exists with other content.

Left out like with render, plus what a controller of the new cluster creates again:
what k3s deploys (--include-distro-managed), what Flux or Argo CD manage (--include-gitops),
and what a controller creates from an owner of the dump.

CRDs are created first; the restore waits until they are established.
--dry-run prints the plan and checks the creates with a server-side dry-run.

```text
dumpall restore <dump-dir> [flags]
```

### Command Flags

```text
      --crd-timeout duration                  How long to wait for created CRDs to be established (default 2m0s)
      --dry-run[=true|false]                  Print the plan, check creates and updates with a server-side dry-run, change nothing
      --existing string                       What to do with resources that already exist: skip (report them), update (server-side apply of namespaced resources, no force), fail (stop before writing if one differs) (default "skip")
  -h, --help[=true|false]                     help for restore
      --include-distro-managed[=true|false]   Also restore what the distribution deploys itself (k3s Addons: coredns, metrics-server, local-path, ...; the Helm charts of k3s HelmCharts). Left out by default, the new cluster deploys its own version
      --include-gitops[=true|false]           Also restore what Flux or Argo CD manage (labels kustomize.toolkit.fluxcd.io/name, helm.toolkit.fluxcd.io/name, annotation argocd.argoproj.io/tracking-id) and the Helm releases of Flux HelmReleases. Left out by default, GitOps applies them again from Git; their Namespaces and CRDs are restored in any case
      --namespace-mapping strings             Restore namespaces under another name, OLD:NEW (see render --namespace-mapping)
  -n, --namespaces string                     Restore only the resources of these namespaces of the dump (comma-separated, globs); _cluster selects the cluster-scoped resources
      --sealed-secrets-key strings            Private key(s) of the Sealed Secrets controller (PEM, or the key Secrets as YAML): restore SealedSecrets of the dump as Secrets
      --strict[=true|false]                   Fail if resources were skipped because they differ
      --update-crds[=true|false]              With --existing=update: also update CRDs that differ (an older CRD may drop served versions)
  -v, --verbose[=true|false]                  List every resource with its action, and the resources that were left out
```

## `dumpall secret`

Write the Secrets with these names as YAML to stdout, separated by ---.
Printable values are written as stringData (decoded from base64), binary values stay in data.
The fields the api-server sets (uid, resourceVersion, creationTimestamp, managedFields,
ownerReferences) and the annotations that hold a copy of the values (kubectl apply, Fleet, kapp) are
removed, so the output applies to any cluster (use kubectl apply --server-side: plain
kubectl apply stores the values in the last-applied annotation).
A service-account-token Secret is bound to the ServiceAccount of its cluster: in another cluster,
Kubernetes deletes it.
The namespace is --namespace, else the namespace of the kubeconfig context, else default.
The output contains the plaintext values: do not commit it to git unencrypted.

```text
dumpall secret <name>... [flags]
```

### Command Flags

```text
      --base64[=true|false]   Keep all values base64-encoded in data, like kubectl get -o yaml
  -h, --help[=true|false]     help for secret
  -n, --namespace string      Namespace of the Secrets (default: the namespace of the kubeconfig context, else default)
```

## `dumpall show-common-ignore-config`

Print the embedded common ignore config

```text
dumpall show-common-ignore-config [flags]
```

### Command Flags

```text
  -h, --help[=true|false]   help for show-common-ignore-config
```

## `dumpall top-churn`

Compare two dump directories and list resources sorted by generation increase per hour.
Both dumps must have been created from the same cluster.

With --dump-wait-dump the command takes both dumps itself, waits between them, then compares.
The dump directories are kept on disk unless --remove is given.
Use --namespaces and --kind to limit the scope of the automatic dumps (both accept comma-separated values).

```text
dumpall top-churn [<dump-a> <dump-b>] [flags]
```

### Command Flags

```text
      --dump-wait-dump string[="7m"]   Take two dumps with a wait between them, then compare (default wait: 7m)
  -h, --help[=true|false]              help for top-churn
      --kind string                    Comma-separated list of kind globs to dump (for --dump-wait-dump, e.g. 'Deployment,StatefulSet')
  -n, --namespaces string              Comma-separated list of namespaces (or globs) to dump (for --dump-wait-dump); _cluster selects cluster-scoped resources
      --remove[=true|false]            Remove the dump directories after comparison (for --dump-wait-dump)
```

## `dumpall version`

Print the version

```text
dumpall version [flags]
```

### Command Flags

```text
  -h, --help[=true|false]   help for version
```
