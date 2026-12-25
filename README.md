# Dump all Kubernetes resources into a directory structure

Dumps all Kubernetes resources of a cluster into a directory structure:

```text
out/NAMESPACE/[GROUP_]KIND/NAME.yaml
```

For example:

```text
out/kube-system/ConfigMap/kubelet-config.yaml
out/kube-system/apps_Deployment/coredns.yaml
out/_cluster/Namespace/kube-system.yaml     (cluster-scoped resources)
```

The YAML is written like `kubectl get -o yaml` does, with `uid`,
`resourceVersion` and `status`. So `kubectl apply -f out/` fails for objects
that already exist in the target cluster, like the built-in ones of a new
cluster. The errors are `metadata.uid: Invalid value: ...: field is
immutable` and `the object has been modified`. To restore a dump, use
[`dumpall restore`](#restore-dumpall-restore) or
[`dumpall render`](#restore-dumpall-render): they remove `uid`,
`resourceVersion`, `status` and similar fields, and order the resources.

dumpall talks to the api-server. The normalization (ignore rules, common
config, output layout) lives in [kubenorm](https://github.com/guettli/kubenorm),
which dumpall uses as a library. **If you only work with YAML files on disk**
(Helm output, CI checks, the
[Rendered Manifests Pattern](https://guettli.github.io/kubenorm/rmp.html)),
use kubenorm directly: it reads stdin, has `kubenorm norm --check`,
`kubenorm diff` and `kubenorm explain`, and does not pull in client-go.

## Install

With [mise](https://mise.jdx.dev), pinned to the latest release:

```terminal
mise use --pin github:guettli/dumpall@latest
```

This writes the exact version to `mise.toml`; `mise upgrade --bump
github:guettli/dumpall` moves to a newer release. mise skips releases younger
than 24 hours (`minimum_release_age`), so `@latest` can be one release behind
for a day. Alternatives: download a
binary from the [releases](https://github.com/guettli/dumpall/releases), or
`go run github.com/guettli/dumpall@latest` (needs Go).

Dump the cluster of your current kubeconfig context:

```terminal
dumpall

Using context "prod" (api-server https://10.0.0.1:6443)

Written: out/cert-manager/Service/cert-manager.yaml
Written: out/cert-manager/Service/cert-manager-webhook.yaml
Written: out/default/Service/kubernetes.yaml
Written: out/_cluster/Namespace/cert-manager.yaml    <-- cluster-scoped resources use the directory "_cluster"
...
```

Pick another cluster with `--context` (and `--kubeconfig`), like kubectl:

```terminal
dumpall --context staging -o out-staging
```

## Options

The resources of kind Secret are not dumped by default. If needed, use `--dump-secrets`.
Printable values are then written as `stringData` (decoded from base64), so
you can read and edit them directly; `kubectl apply` accepts `stringData` and
the api-server stores it in `data`. Values that are not printable text (binary
data, or control characters other than newline, tab and carriage return) stay
base64-encoded in `data`. Use `--secrets-as-stringdata=false` to keep all
values base64-encoded in `data`, like `kubectl get -o yaml`.

Without `--dump-secrets`, dumpall also replaces credentials outside of
Secrets with `REDACTED` (kubenorm's `--redact-secrets`): environment values
with a credential name (`DB_PASSWORD`), `--password=...` arguments, passwords
in URLs, private keys and tokens in any string (a ConfigMap), and the
`release` of Helm release ConfigMaps (`HELM_DRIVER=configmap`, Helm 2
Tiller). A dump is then not a complete backup: applying it sets these values
to `REDACTED`. Put credentials into Secrets and use `--dump-secrets` with
encryption.

Dumps made with `--dump-secrets` contain plaintext secrets (base64 is an
encoding, not protection). Don't commit them unencrypted: use
`--sops-age-recipient` (see [Encrypted secrets](#encrypted-secrets-sops--age)).
To reduce accidental leaks, with `--dump-secrets` dumpall:

- creates files with mode 0600 and directories with mode 0700, so only you
  can read them (this includes missing parent directories of `--out-dir`).
- removes the annotations of Secrets that hold a copy of the whole manifest,
  values included: `kubectl.kubernetes.io/last-applied-configuration`
  (kubectl apply), `objectset.rio.cattle.io/applied` (Fleet, Rancher) and
  `kapp.k14s.io/original` (kapp).
- warns if the output directory is inside a git worktree (unless the secrets are encrypted or sealed).

With `--sops-age-recipient` or sealing, only Secrets are encrypted. If
another resource holds a credential that the redaction above finds, dumpall
fails with an error that lists every such file and field (not the value)
instead of writing them in plaintext. Move the value into a Secret, or drop
the field (`removeFields`) or the resource (`skipResources`) with
`--ignore-config` (not with `--backup`, which needs every value). The detection looks for names and formats (see kubenorm):
a value that is only the name of a Secret (`DB_SECRET=db-credentials`) can
match too, and a password in a config file under a name of its own is not
found.

`dumpall diff --dump-secrets` prints changed secret values in the diff (it
warns about that), so don't use it where the output gets logged. Its
temporary directories are removed on Ctrl-C, too.

### A single Secret (`dumpall secret`)

To get one Secret with readable values, without dumping the cluster:

```terminal
dumpall secret -n shop db-credentials
```

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: db-credentials
  namespace: shop
stringData:
  host: db.shop.svc
  password: example-only
type: Opaque
```

- Printable values are in `stringData`, binary values stay base64 in `data`.
- The fields the api-server sets (`uid`, `resourceVersion`,
  `creationTimestamp`, `managedFields`, `ownerReferences`) are removed, and
  so are the annotations that hold a copy of the values (kubectl apply,
  Fleet, kapp). You can edit the output and apply it to any cluster.
- Apply it with `kubectl apply --server-side -f FILE`. Plain `kubectl apply`
  would store the values in the last-applied annotation.
- A service-account-token Secret is bound to the ServiceAccount of its
  cluster. In another cluster, Kubernetes deletes it.
- Several names write several Secrets, separated by `---`. If one is missing,
  the others are written and the command fails.
- `-n` is one namespace, like in kubectl. Without it, the namespace of the
  kubeconfig context is used, else `default`. `--context` and `--kubeconfig`
  work like for a dump.
- `--base64` keeps all values base64-encoded in `data`, like
  `kubectl get -o yaml`.
- The output holds the values in plaintext. Don't commit it unencrypted. A
  file written with `>` is readable by others unless you set `umask 077`.

### Backup (`--backup`)

`--backup` makes a dump to restore from (see [Restore](#restore-dumpall-restore)):

```terminal
dumpall --backup --sops-age-recipient age1... --clean-out-dir -o backup
```

- It includes the Secrets (`--dump-secrets`) and requires them encrypted:
  `--sops-age-recipient`, or `--sealed-secrets-cert` /
  `--sealed-secrets-controller`.
- It fails if a resource type could not be listed (`--strict`); accept known
  gaps with `--allow-unlisted`.
- It refuses flags that drop resources or fields a restore needs:
  `--ignore-config`, `--ignore-config-use-common`, `--skip-owned`. Filters
  that select what to back up (`--namespaces`, `--kind`,
  `--exclude-namespaces`, ...) are allowed.
- `_dumpall_meta.yaml` records `backup: true`.

Objects created by controllers (owned objects) are in the backup; `dumpall
restore` and `dumpall render` leave them out when restoring.

### Restore (`dumpall restore`)

`dumpall restore DIR` restores a dump into the cluster of the current
context. It creates what is missing and does not change what exists, like
Velero, Kasten and AKS Backup do by default:

```terminal
export SOPS_AGE_KEY_FILE=~/.config/sops/age/keys.txt
dumpall --context new restore --dry-run backup   # the plan, nothing is written
dumpall --context new restore backup
```

It selects, decrypts, cleans and orders the resources like
[`dumpall render`](#restore-dumpall-render) (`-n`, `--namespace-mapping`,
`--sealed-secrets-key` work the same), and leaves out the same resources.
It creates the CRDs first and waits until they are established.

For each resource it prints one of:

- **create**: it does not exist. Created with server-side apply, field
  manager `dumpall-restore`, no force (a resource a controller created
  meanwhile, like the `default` ServiceAccount of a new namespace, is merged).
- **unchanged**: it exists with the content of the dump (compared after
  removing what the api-server sets).
- **skipped, differs**: it exists with other content, the differing fields
  are listed. It is not changed.
- **update**: like Velero, the `imagePullSecrets` of the dump are added to
  a ServiceAccount that exists (the `default` ServiceAccount of a new
  namespace); its other fields stay. With `--existing=update` namespaced
  resources that differ are updated with server-side apply (no force). A
  field another field manager changed is a conflict: reported, not forced. A
  field that only the cluster has stays, the report lists it.
- **kept, cluster-scoped**: with `--existing=update`, cluster-scoped resources
  that differ are not changed (an older CRD can drop served versions;
  `--update-crds` updates CRDs).
- **error**: the create or update failed, or the cluster does not serve the
  type (missing CRD). The other resources are restored; the exit code is 1.

`--existing=fail` stops before writing anything if a resource exists with
other content or could not be read. `--strict` fails if resources were
skipped because they differ. Running restore again is safe: it creates what
is still missing and changes nothing else. The comparison ignores what
controllers write after a create (the revision of a Deployment, the binding
annotations and `volumeName` of a PVC, the token Secrets of a
ServiceAccount); a resource a controller or user changed since shows as
differing.

`--dry-run` checks creates and updates with a server-side dry-run (webhooks
and admission policies run, nothing is stored). Resources in a namespace or
of a CRD the restore creates can not be checked before.

**What a controller of the new cluster creates again is left out** (by
render too), and listed by owner:

- What **k3s** deploys from its manifests directory (coredns, metrics-server,
  local-path, ... with the annotation `objectset.rio.cattle.io/owner-gvk`),
  the k3s `Addon` objects, and the Helm releases of k3s `HelmChart`s
  (resources and release Secrets). The new cluster deploys its own version;
  an old one would stay until the next k3s upgrade. `--include-distro-managed`
  restores them.
- What **Flux** or **Argo CD** manage (labels
  `kustomize.toolkit.fluxcd.io/name`, `helm.toolkit.fluxcd.io/name`,
  annotation `argocd.argoproj.io/tracking-id`), the resources of the Helm
  releases of Flux `HelmRelease`s, and their release records (Secrets of type
  `helm.sh/release.v1`, also sealed; with them helm-controller would not
  install the release again). GitOps applies them again from Git.
  `--include-gitops` restores them (a cluster without GitOps, or Git is
  gone). Kept in any case: Namespaces and CRDs (the other restored resources
  need them before Flux runs), Secrets, PVCs and PVs (state: a chart's
  generated password must match the data in the volume).
- What an operator renders from its custom resource (Services,
  ServiceAccounts, Roles, RoleBindings, workloads, PodDisruptionBudgets,
  Ingresses, NetworkPolicies, ServiceMonitors, ... with a controlling owner
  reference) if the owner comes back: restored, or created again by GitOps.
  Custom resources owned by custom resources are kept (Cluster API Machines,
  Crossplane managed resources: they stand for machines or cloud resources).

A cluster managed by Flux, restored into a new cluster:

1. `dumpall restore backup`: Namespaces, CRDs, Secrets that are not in Git
   (for example the `sops-age` Secret Flux decrypts with), and the resources
   no GitOps manages.
2. `flux bootstrap ...` (or install Flux as before): Flux applies the rest
   from Git.

The order does not matter much: restore does not change what Flux created,
and Flux takes over what restore created. Data in volumes and databases is
not in a dump: restore a CloudNativePG cluster with `bootstrap.recovery` from
its object store, not by applying its old `Cluster` with `initdb` (that
creates an empty database). CNPG `Backup`s that ran are left out (restored,
they would take a new backup); a recovery from a volume snapshot `Backup`
needs it from the dump (`--verbose` lists them).

### Restore (`dumpall render`)

`dumpall render DIR` writes a dump as one YAML stream for
`kubectl apply --server-side -f -`. `kubectl apply` changes resources that
exist; [`dumpall restore`](#restore-dumpall-restore) creates only what is
missing. It works for any dump (see below for
dumps without `--backup`). Custom resources need their CRDs established, so
restore in two steps:

```terminal
export SOPS_AGE_KEY_FILE=~/.config/sops/age/keys.txt
dumpall render --crds-only backup | kubectl apply --server-side -f -
kubectl wait --for condition=established crd --all
dumpall render --skip-crds backup | kubectl apply --server-side -f -
```

To restore only some namespaces, or under another name (like
`velero restore --include-namespaces` and `--namespace-mappings`):

```terminal
dumpall render -n shop,_cluster --namespace-mapping shop:shop-restore backup | kubectl apply --server-side -f -
```

`-n` selects by the namespace in the dump (Secrets of other namespaces are
not decrypted); `_cluster` selects the cluster-scoped resources (CRDs,
ClusterRoles, webhooks, ...). A Namespace object is selected by its name, so
`-n shop,_cluster` creates the Namespace `shop` only. Mind that `_cluster`
also brings webhooks and APIServices whose Services may not be restored: a
webhook with `failurePolicy: Fail` then blocks applies. render warns about
`-n` entries and mapping sources that match no namespace of the dump.

`--namespace-mapping OLD:NEW` changes the namespace of the resources, the name
of the Namespace object, the namespaces that bindings (ServiceAccount
subjects), PersistentVolume claims, webhooks, CRD conversion webhooks,
APIServices and admission policy bindings (`paramRef`) refer to, and
`kubernetes.io/metadata.name` in `namespaceSelector`s (NetworkPolicies,
webhooks, ...). It does not change namespaces inside strings, like
`svc.shop.svc.cluster.local` in an env value or a ConfigMap, nor Helm release
Secrets (`helm` then sees the release in the old namespace). PVCs keep their
`volumeName`: they bind to the PersistentVolume of the dump.

Rendering into the cluster of the dump (cloning a namespace): the mapped
cluster-scoped resources (ClusterRoleBindings, PersistentVolumes, webhooks)
would replace the originals, render warns about each. SealedSecrets (strict or
namespace-wide scope, dumpall seals strict) only unseal in their namespace:
with a mapping, render refuses them unless `--sealed-secrets-key` writes them
as Secrets. render refuses a mapping that makes two rendered resources one
(`-n shop,db --namespace-mapping shop:db`).

What render does:

- **Decrypts** the SOPS Secrets (age identities like the sops CLI reads them).
  SealedSecrets stay SealedSecrets, the controller unseals them; restore its
  key first, or pass `--sealed-secrets-key` to write Secrets instead. render
  refuses to write to a terminal: the output contains plaintext Secrets.
- **Orders** the resources: CRDs, Namespaces, cluster-scoped resources,
  ServiceAccounts, Secrets, ConfigMaps, RBAC, PVCs, Services, the workloads
  and custom resources, and last webhooks and APIServices (they would block
  the other applies until their backends run).
- **Removes** what the api-server sets or what does not fit a new cluster:
  `uid`, `resourceVersion`, `creationTimestamp`, `generation`,
  `managedFields`, `ownerReferences`, `status`, the `clusterIP` of Services,
  the `nodeName` of Pods, the generated selector of Jobs, the token of
  service-account-token Secrets, the `uid` in the `claimRef` of
  PersistentVolumes, the rules of aggregated ClusterRoles.
- **Leaves out** what Kubernetes or a controller creates again, or what
  would run again, and counts it on stderr (`--verbose` lists it):
  - derived objects with a controlling owner reference: Pods, ReplicaSets,
    ControllerRevisions, Endpoints, EndpointSlices, Jobs of a CronJob; and
    what an operator renders from an owner that comes back, see
    [`dumpall restore`](#restore-dumpall-restore). Other owned objects hold
    state (Secrets of operators, CA certificates and Machines of Cluster
    API, ...): they are kept without the owner reference, and their
    controller adopts them again.
  - cert-manager CertificateRequests, Orders and Challenges, Leases, and
    CloudNativePG Backups that ran (restored, they would take a new backup).
  - what k3s deploys and what Flux or Argo CD manage, see
    [`dumpall restore`](#restore-dumpall-restore).
  - finished Jobs and Pods (Complete, Failed, Succeeded): they would run
    again.
  - runtime state: Nodes and CSINodes, metrics, Events, IPAddresses (Service
    IP allocations), k3s ETCDSnapshotFiles.
  - what the control plane or installer of a cluster creates: RBAC and API
    Priority and Fairness defaults of the api-server, APIServices of built-in
    and CRD groups, the ServiceCIDR `kubernetes`, the Service
    `default/kubernetes`, `kube-root-ca.crt`, kubeadm ConfigMaps
    (`kubeadm-config`, `cluster-info`, `kube-proxy`, `kubelet-config`),
    `extension-apiserver-authentication`, bootstrap tokens, k3s node
    passwords and serving certificates, and objects of the addon manager
    (`addonmanager.kubernetes.io/mode`). Your own objects in `kube-system`
    are restored.
- **Warns** about PersistentVolumes with `reclaimPolicy: Delete` (if the old
  cluster still runs, both use the same volume) or a `nodeAffinity` (bound to
  nodes of the old cluster).

It warns if the dump was not made with `--backup` (it may lack Secrets,
resources or fields; credentials outside Secrets are `REDACTED` unless the
dump was made with `-s`) or lacks resource types.

Limits and advice:

- The commands above are for a **new cluster**. Restoring into the **same
  cluster** (objects deleted by mistake): select what you need with
  `--namespaces`/`--kind` when making the backup or edit the stream, and
  expect conflicts with fields owned by Helm or `kubectl apply`.
  `--force-conflicts` resolves them, but then `kubectl` owns those fields and
  a later `helm upgrade` conflicts.
- Webhooks and APIServices are applied last. Pods created before an
  injecting webhook (Istio, Linkerd, Vault) runs start without the sidecar:
  `kubectl rollout restart` them. Custom resources whose CRD has a
  conversion webhook fail while the webhook does not run yet: apply the
  stream again once it runs.
- The ownerReferences are removed, so garbage collection of objects that
  were owned starts again only when their controller adopts them.
- Services get a new `clusterIP`, also if it was set on purpose.
- Objects that a new cluster already has, with immutable fields (a
  StorageClass, CSIDriver, PriorityClass with other values), fail to apply;
  `kubectl apply` reports them and applies the rest. Check for two default
  StorageClasses.
- Sealed Secrets: the controller's key is in the backup, sealed with itself.
  Keep a copy of the key outside the cluster, or the SealedSecrets cannot be
  restored. With SOPS, restart a Sealed Secrets controller after restoring
  its key Secrets.
- PersistentVolume data is not in a dump; back it up separately (for example
  with volume snapshots).
- Write the stream to a file only with `umask 077`: it contains plaintext
  Secrets.

### Resource types that cannot be listed (`--strict`)

If dumpall cannot list a resource type (missing RBAC, a broken conversion
webhook, an aggregated API like metrics-server that is down), the dump lacks
all resources of that type. dumpall writes the rest and prints a warning on
stderr, even with `--quiet`:

```text
Warning: 1 resource type could not be listed, the dump lacks their resources:
  objectstores.barmancloud.cnpg.io: objectstores.barmancloud.cnpg.io is forbidden: ...
```

For backups and cron jobs use `--strict`: dumpall still writes the dump, but
exits with an error, so the gap does not go unnoticed. Accept known gaps with
`--allow-unlisted`, globs in the `RESOURCE.GROUP` format of RBAC (core types
have no group: `endpoints`). If the discovery of a whole API group fails, the
group is reported as `*.GROUP`:

```terminal
dumpall --strict --allow-unlisted '*.metrics.k8s.io' --clean-out-dir -o out
```

With `--quiet`, allowed types are not printed.

- The types that could not be listed are recorded in `_dumpall_meta.yaml`
  (`unlisted:`), so the gap stays visible after the output is gone.
- `--strict` checks the exit code after writing. With `--clean-out-dir` the
  previous dump is already replaced, so check the exit code before you commit
  the dump to git.
- `dumpall diff` does not show the resources of a type the cluster side
  cannot list as "deleted from cluster"; the skip summary lists them with the
  reason `type could not be listed from the cluster`. Likewise, types the
  local dump lacks (`unlisted:` in its `_dumpall_meta.yaml`) are not shown as
  added. `dumpall diff --strict` (with `--allow-unlisted`) exits with an error
  after the diff if the cluster side lacks types.
- `dumpall top-churn` notes the types a dump lacks; a type missing in one dump only changes the
  "Only in" counts.
- If the discovery of an API group fails, dumpall does not know its kinds, so
  the group counts even if `--kind`, `--namespaces` or the ignore config would
  skip all of it (for example `*.metrics.k8s.io` with the common config, which
  skips PodMetrics and NodeMetrics). Allow it with `--allow-unlisted`.

### Encrypted secrets (SOPS + age)

With `--sops-age-recipient`, dumpall encrypts the values of Secrets with
[SOPS](https://github.com/getsops/sops) for [age](https://age-encryption.org)
keys before writing them. Their plaintext never touches the disk; credentials
that the redaction finds outside of Secrets are an error (see above):

```terminal
age-keygen -o ~/.config/sops/age/keys.txt     # once; prints the public key (age1...)

dumpall -s --sops-age-recipient age1... --clean-out-dir -o out
```

- Only `data` and `stringData` are encrypted (`encrypted_regex:
  ^(data|stringData)$`). Name, labels and annotations stay readable, so the
  dump can still be diffed and grepped. Other kinds are not encrypted.
- The MAC covers only the encrypted values (`mac_only_encrypted`), so you can
  change a label in git without breaking the file.
- The files are normal SOPS files: `sops decrypt out/NS/Secret/NAME.yaml`
  works, and tools built on SOPS (Flux, ksops, helm-secrets) can read them.
  Restore with [`dumpall render`](#restore-dumpall-render): it decrypts and removes
  the `uid` and `resourceVersion` that a new cluster rejects.
- SOPS output differs on every run. With `--clean-out-dir`, dumpall keeps the
  encrypted file of the previous dump if the Secret did not change (same
  `uid` and `resourceVersion`, which the api-server changes on every update,
  and same metadata and recipients). So git only shows real changes.
- Several recipients: repeat the flag or separate them with commas. A recipient
  can be an X25519 key (`age1...`), a post-quantum key (`age1pq1...`) or an SSH
  public key.
- `dumpall diff -s out` decrypts the dump into a temporary directory (0700,
  removed afterwards, also on Ctrl-C). It reads the age keys
  like the sops CLI (`SOPS_AGE_KEY_FILE`, `SOPS_AGE_KEY`,
  `~/.config/sops/age/keys.txt`, ...). Without `-s`, the encrypted values are
  ignored like plaintext ones.

The encryption uses [minisops](https://github.com/guettli/minisops), the SOPS
code for age without the cloud SDKs of the SOPS module.

### Sealed secrets

With `--sealed-secrets-cert` (or `--sealed-secrets-controller`), dumpall writes
each Secret as a [SealedSecret](https://github.com/bitnami-labs/sealed-secrets).
The controller creates the Secrets from them. No key is needed where you
apply. Apply the dump with [`dumpall render`](#restore-dumpall-render) (see
above). Their plaintext never touches the
disk; credentials that the redaction finds outside of Secrets are an error
(see above).

```terminal
kubeseal --fetch-cert > cert.pem               # or a URL, like kubeseal --cert

dumpall -s --sealed-secrets-cert cert.pem --clean-out-dir -o out
dumpall -s --sealed-secrets-controller kube-system/sealed-secrets-controller --clean-out-dir -o out
```

- Sealing is done by the kubeseal library: the files are the same as
  `kubeseal -o yaml` writes. The scope is strict (bound to namespace and
  name) unless the Secret has a scope annotation.
- The SealedSecret replaces the Secret at its path (`out/NS/Secret/NAME.yaml`).
  Name, labels and annotations stay readable in `spec.template`.
- Secrets that the controller created from a SealedSecret are skipped: the
  SealedSecret is their source and is dumped as it is
  (`out/NS/bitnami.com_SealedSecret/`). Such a Secret is recognized by its
  owner reference or by a SealedSecret of the same namespace and name (patch
  mode). If filters (`--kind`, `--name-regex`, ignore config) leave out the
  SealedSecret, the Secret is missing from the dump.
- With `--clean-out-dir`, unchanged Secrets keep their sealed file (same `uid`,
  `resourceVersion`, metadata and certificate), so git only shows real
  changes.
- Only the controller with the private key can unseal. Back up the key
  (`kubectl get secret -n kube-system -l sealedsecrets.bitnami.com/sealed-secrets-key -o yaml`)
  in a safe place, apart from the dump: the dump contains the key Secrets
  too, but sealed with themselves (dumpall warns). To restore a lost cluster,
  apply the key Secrets before installing the controller. The controller
  renews its key every 30 days by default; back up the new key, too.
- `dumpall diff -s --sealed-secrets-key key.yaml out` unseals the dump into
  a temporary directory (0700, removed afterwards, also on Ctrl-C; the key file: PEM or the key Secrets as YAML, like
  `kubeseal --recovery-unseal --recovery-private-key`). Without `-s`, no key
  is needed.

SOPS or Sealed Secrets? Sealed Secrets: no key where you apply, but one key
per cluster, held by its controller. SOPS: one or more age keys of your own,
works without a controller and for any cluster, but `dumpall render` needs
the age key.

To dump only specific namespaces, use `--namespaces` (or `-n`) with a comma-separated list, for example `--namespaces kube-system,default`. Entries may be globs (`'team-*'`), and `_cluster` selects the cluster-scoped resources (including all Namespace objects), like the `_cluster/` directory of the dump: `--namespaces 'demo,_cluster'`. A Namespace object is also selected by its own name. When dumping from the api-server, each entry must match an existing namespace (or `_cluster`); when reading files (`--read-yaml-from`, `diff`, `check-normalized`), an entry that matches no resource prints a warning.

To dump only resources whose `metadata.name` matches a regex, use `--name-regex` (or `-x`), for example `--name-regex '^kube-apiserver-.*'`.

To dump only resources whose labels match a label selector, use `--selector` (or `-l`), like `kubectl get -l`, for example `-l 'app.kubernetes.io/part-of=shop,tier!=cache'`. The api-server filters, so other resources are not transferred. The selector applies to every kind, Namespaces and CRDs too: a `--backup` with `-l` lacks the unlabeled ones, so a restore with `dumpall render` may need them from elsewhere. `dumpall diff` has the same flag; it filters the local dump by the labels in its files, so select by labels the dump kept (the common config removes some, for example `argocd.argoproj.io/instance` and `helm.sh/chart`).

To keep a single resource out of every dump (also out of `--backup`), label it `dumpall.guettli.github.io/exclude=true`, like `velero.io/exclude-from-backup` for Velero:

```terminal
kubectl label configmap scratch dumpall.guettli.github.io/exclude=true
```

The label excludes only the labeled resource: a labeled Namespace is not dumped, but the resources in it are (use `--exclude-namespaces` for that).

With a selection (`--namespaces`, `--kind`, `--name-regex`, `--selector`, `--read-resource-names-from`), `--include-related` also dumps the cluster-scoped resources the selected resources need, like Velero adds the CRDs of the custom resources it backs up:

- the Namespace objects of their namespaces,
- the CRDs of the custom resources,
- the ClusterRoleBindings whose subjects are ServiceAccounts of those namespaces (or the group `system:serviceaccounts:NAMESPACE`), and the ClusterRoles of those and of RoleBindings,
- the PersistentVolumes of PVCs, and the StorageClasses of PVCs, PersistentVolumes and StatefulSet volume claim templates,
- the IngressClasses of Ingresses, the PriorityClasses and RuntimeClasses of Pod templates,
- the webhook configurations and APIServices backed by Services of those namespaces.

The exclude label, the ignore config, `--skip-name-glob` and `--skip-owned` still apply to them. Restore such a dump with `dumpall render`: it orders CRDs first, and removes the `claimRef` uid of PersistentVolumes so they bind to the new PVCs. A PersistentVolume with `persistentVolumeReclaimPolicy: Delete` restored into a second cluster points to the same disk: deleting its PVC there deletes the disk (render warns about PersistentVolumes).

```terminal
dumpall --backup --sops-age-recipient age1... -n shop --include-related -o shop-backup
```

`dumpall diff` has no `--include-related`: `diff -n shop shop-backup` compares the namespace and counts the related files as skipped (`resource without namespace`); compare them with `--kind`, for example `diff --kind CustomResourceDefinition shop-backup` shows the other CRDs of the cluster as added.

To skip resources whose `metadata.name` matches a glob, use `--skip-name-glob`, for example `--skip-name-glob 'foo-*'` skips every resource whose name starts with `foo-`. The glob is anchored, so `foo-*` matches `foo-bar` but not `myfoo-bar`. For more selective skipping (by kind, group, or namespace too), use `skipResources` in the ignore config (see below).

To skip resources that are created by a controller or operator (i.e. resources with an entry in
`metadata.ownerReferences`, controlling or not), use `--skip-owned` (or `-O`). For example,
Pods owned by a ReplicaSet, ReplicaSets owned by a Deployment, Jobs owned by a CronJob, or the
RoleBindings Strimzi creates for a Kafka (with `controller: false`) will be skipped. Manifests
written by hand or rendered by a tool cannot contain an owner reference (it needs the uid of the
owner). A few controllers add one to objects you wrote, though: Cluster API to the ConfigMaps and
Secrets of a ClusterResourceSet and to the templates of a ClusterClass.

`--skip-owned` also skips resources that Kubernetes autogenerates without an owner reference:

- ClusterRoles with an `aggregationRule` field (their `rules` are reconciled from other ClusterRoles).
- RBAC resources bootstrapped by the apiserver (those labeled `kubernetes.io/bootstrapping=rbac-defaults`).
- The `default` ServiceAccount that the service-account controller creates in every namespace.
- The `kube-root-ca.crt` ConfigMap that the root-ca-cert-publisher creates in every namespace.

EndpointSlices that the endpointslice controllers generate from Services are never dumped;
hand-written ones (for a Service without selector) are. The api-server reconciles the
Endpoints and the EndpointSlice of the Service `default/kubernetes`; they are never dumped.
The same holds for Endpoints: those the endpoints controller generates for a Service with a
selector are never dumped; hand-written ones (for a Service without
selector) are. The EndpointSliceMirroring controller recreates the EndpointSlices of
hand-written Endpoints, so those EndpointSlices are not dumped either. Endpoints used as a
leader election lock (annotation `control-plane.alpha.kubernetes.io/leader`) are skipped like
Leases. Some operators keep their state in Endpoints without a Service selector, for example
Patroni (Zalando postgres-operator); skip those with `skipResources` in the ignore config:

```yaml
skipResources:
  - kind: Endpoints
    name: my-postgres*
```

Deprecated, will be removed: `--read-yaml-from` (use `kubenorm norm`),
`diff --read-yaml-from` (use `kubenorm diff`) and `check-normalized` (use
`kubenorm norm --check`). They still work and print a warning on stderr.

```terminal
# instead of: dumpall --read-yaml-from ./manifests --ignore-config-use-common -o ./normalized
kubenorm norm ./manifests -o ./normalized
```

To dump only a specific subset of resources from the api-server, use `--read-resource-names-from` with a file or directory of YAML manifests. dumpall reads the `kind`, `namespace`, and `name` of each resource in those files and dumps only the matching resources from the cluster. See [Pre-Deploy](#pre-deploy).

Ignore rules are optional and off by default:

1. No ignore flag: no ignore rules are applied.
2. `--ignore-config-use-common`: use the common config of kubenorm to reduce diff noise from server-managed fields and defaults.
3. `--ignore-config rules.yaml`: use only the rules from your YAML file.
4. `--ignore-config-use-common --ignore-config rules.yaml`: use both.

`dumpall show-common-ignore-config` prints the common config. The config format
(`removeFields`, `skipResources`, `excludeNamespaces`, `quantityFields`, ...)
is documented in the [kubenorm docs](https://guettli.github.io/kubenorm/config.html).
Use `kubenorm explain` to see which rule changes or drops what.

dumpall reads the CRDs of the cluster, so quantities in custom resources are
canonicalized like in `kubenorm norm` (`1000m` becomes `"1"`). Without the
permission to list CRDs it warns and writes them as the api-server returns
them.

To exclude entire namespaces from the dump — including the `Namespace` object **and** every resource inside — use the `excludeNamespaces` key of the config, or the `--exclude-namespaces` flag:

```terminal
dumpall --exclude-namespaces 'foo-*,test-*'
```

Patterns are globs. Excluded namespaces are filtered by the api-server (field selector), so their resources are not transferred.

## Usage

<!-- usage:start -->
```text
Read resources from the api-server and dump each resource to a file.

The normalization is done by kubenorm (https://github.com/guettli/kubenorm).
For YAML files on disk (helm output, Rendered Manifests Pattern, CI checks)
use kubenorm directly.

Usage:
  dumpall [flags]
  dumpall [command]

Available Commands:
  check-normalized          Deprecated, use kubenorm norm --check
  completion                Generate the autocompletion script for the specified shell
  diff                      Diff the current cluster state against a local dump
  gendocs                   Generate usage.md from the command tree
  help                      Help about any command
  render                    Write a dump as one YAML stream to restore it with kubectl apply --server-side
  restore                   Restore a dump into the cluster: create what is missing, report what exists
  secret                    Write Secrets as YAML to stdout, with the values as plain text (stringData)
  show-common-ignore-config Print the embedded common ignore config
  top-churn                 Show resources with the highest generation increase rate between two dumps
  version                   Print the version

Flags:
      --allow-unlisted strings                  With --strict: resource types that may fail to list, as RESOURCE.GROUP globs like in RBAC (e.g. 'objectstores.barmancloud.cnpg.io,*.metrics.k8s.io'); a group whose discovery failed is reported as *.GROUP
      --backup[=true|false]                     A dump to restore from (see 'dumpall render'): implies --dump-secrets and --strict, requires --sops-age-recipient or --sealed-secrets-cert/--sealed-secrets-controller, and refuses --ignore-config, --ignore-config-use-common and --skip-owned
      --clean-out-dir[=true|false]              Remove out-dir before dumping (only if it contains nothing but *.yaml files)
      --comment string                          Additional comment line to add at the top of each output YAML file
      --context string                          The kubeconfig context to use (default: current-context)
  -m, --dump-managed-fields[=true|false]        Dump managed fields (disabled by default)
  -s, --dump-secrets[=true|false]               Dump secrets (disabled by default)
      --exclude-namespaces string               Comma-separated list of namespace globs to fully exclude (e.g. 'foo-*,test-*'). Drops the Namespace object plus all resources inside; uses fieldSelector to skip those namespaces api-server-side
  -h, --help[=true|false]                       help for dumpall
      --ignore-config file                      Path to a YAML file with ignore rules
      --ignore-config-use-common[=true|false]   Use the embedded common ignore config
      --include-related[=true|false]            Also dump the cluster-scoped resources the dumped resources need, although --namespaces, --kind, --name-regex or --selector do not select them: the Namespace objects, the CRDs of custom resources, the ClusterRoleBindings of their ServiceAccounts and the ClusterRoles of those and of RoleBindings, the StorageClasses and PersistentVolumes of PVCs, IngressClasses, PriorityClasses, RuntimeClasses, and the webhook configurations and APIServices backed by their Services. The exclude label, the ignore config and --skip-owned still apply
      --kind string                             Comma-separated list of kind globs to dump (e.g. 'ConfigMap,Secret,Cluster*')
      --kubeconfig string                       Path to the kubeconfig file (default: $KUBECONFIG or ~/.kube/config)
      --metrics-file string                     Write the outcome of the run (success, duration, resources per kind) to this file in the Prometheus text format, for the textfile collector of the node-exporter (name it *.prom). Written also when the run fails. Must be outside the out-dir
  -x, --name-regex string                       Only dump resources where metadata.name matches this regex
  -n, --namespaces string                       Comma-separated list of namespaces (or globs) to dump; _cluster selects cluster-scoped resources
  -o, --out-dir dir                             Output directory (must not exist) (default out)
  -q, --quiet[=true|false]                      Quiet, suppress output
      --read-resource-names-from path           Read resource identifiers (kind/namespace/name) from a YAML file or directory and dump only those resources. Useful to dump a specific subset of cluster resources from the api-server.
      --read-yaml-from path                     Deprecated, use kubenorm norm. Read YAML manifests from a file or directory instead of connecting to the api-server.
      --sealed-secrets-cert string              With --dump-secrets (-s): write Secrets as SealedSecrets (https://github.com/bitnami-labs/sealed-secrets), sealed with this certificate (file or URL, like kubeseal --cert). The controller creates the Secrets; apply the dump with 'dumpall render'. Secrets created by a SealedSecret are skipped (the SealedSecret is their source). With --clean-out-dir, unchanged Secrets keep their sealed file
      --sealed-secrets-controller string        Like --sealed-secrets-cert, but fetch the certificate from the controller through the api-server (namespace/name, e.g. kube-system/sealed-secrets-controller)
      --secrets-as-stringdata[=true|false]      With --dump-secrets (-s): write printable secret values as stringData (decoded from base64), so they are easy to read and edit; binary values stay in data. Use --secrets-as-stringdata=false to keep everything base64-encoded in data (default true)
  -l, --selector string                         Only dump resources whose labels match this label selector, like kubectl get -l (e.g. 'app=web,tier!=cache'). The api-server filters, so other resources are not transferred. Resources labeled dumpall.guettli.github.io/exclude=true are never dumped
      --skip-name-glob string                   Skip resources where metadata.name matches this glob (e.g. 'foo-*' skips names starting with 'foo-')
  -O, --skip-owned[=true|false]                 Skip resources that have an owner reference, controlling or not (e.g., Pods owned by a ReplicaSet, RoleBindings of a Strimzi Kafka), or that Kubernetes autogenerates from other resources (e.g., aggregated ClusterRoles)
      --sops-age-recipient sops decrypt         With --dump-secrets (-s): encrypt the values of Secrets (data, stringData) with SOPS for these age recipients (age1..., comma-separated or repeated). sops decrypt reads the files. With --clean-out-dir, unchanged Secrets keep their encrypted file, so git shows only real changes
      --strict[=true|false]                     Exit with an error if a resource type could not be listed (missing RBAC, broken aggregated API, ...), after writing the dump. Without --strict a warning is printed

Use "dumpall [command] --help" for more information about a command.
```
<!-- usage:end -->

For details on all subcommands and flags see [usage.md](usage.md).

## Diff with the cluster

`dumpall diff out` compares the cluster with the dump in `out`; the dump is
the old side, the cluster the new one. If filters dropped resources, a
summary on stderr counts them per reason and kind, for each side:

```text
Skipped resources                          old  new
  --namespaces: namespace not selected
    ConfigMap                                3   40
  --skip-owned: has ownerReference
    RoleBinding.rbac.authorization.k8s.io    0   12
  Secret, the cluster side has none without --dump-secrets
    Secret                                   7    -
  -: not listed from the cluster, so not counted
```

dumpall does not fetch some resources from the api-server at all: the kinds
that `--kind`, a `skipResources` rule for a whole kind or its built-in list
(ReplicaSets, Leases, Events, ...) excludes, the Secrets without
`--dump-secrets`, the resources in the namespaces of
`--exclude-namespaces` (field selector), and the resources that do not match
`--selector` (label selector). The cluster side cannot count them,
so it shows `-` for those rows. On the dump side these filters run per
resource, so they are counted there. EndpointSlices and Endpoints that
Kubernetes generates (and leader election locks) are dropped from the dump
side too, with the reason `generated by Kubernetes, ...` and `-` for the
cluster side; Endpoints of clusters before 1.33 without the managed-by label
are not detected.

Dumps are read like kubectl reads YAML 1.1: an unquoted `namespace: n` or a
label value `enabled: true` in a hand-edited dump is an error (quote it).
dumpall itself always writes such values quoted.

`--no-skip-summary` hides the summary.

## Dump metadata

Every dump from the api-server has a `_dumpall_meta.yaml` that tells how it was
made, so a dump found months later is self-describing:

```yaml
dumpedAt: 2026-12-19T10:00:00Z
clusterHost: https://10.0.0.1:6443
unlisted:               # types that could not be listed, see --strict
    - deployments.apps
dumpallVersion: v0.70.0
context: prod
serverVersion: v1.34.2
flags:                  # the flags given, except -o, -q, --clean-out-dir, --kubeconfig and --context
    namespaces: shop
    skip-owned: "true"
    ignore-config: rules.yaml   # paths: only the file name; URLs: only the host
resourceCount: 42
resources:              # per kind (Kind.group, Kind for the core group)
    ConfigMap: 7
    Deployment.apps: 3
```

## Container image and CronJob

Every release is also a container image, `ghcr.io/guettli/dumpall:vX.Y.Z`
(and `:latest`), for linux/amd64 and linux/arm64. It holds only the static
binary and runs as non-root.

[examples/cronjob/dumpall.yaml](examples/cronjob/dumpall.yaml) runs dumpall
every night in the cluster (in-cluster config, a read-only ClusterRole) and
pushes the dump to a git repository: git history is the retention, and every
change of the cluster is a commit (a run without changes besides
`_dumpall_meta.yaml` commits nothing). For a backup to restore from, replace
`--skip-owned` and `--ignore-config-use-common` (`--backup` refuses them) with
`--backup` and `--sops-age-recipient`; the ClusterRole may read Secrets
already.

## Monitoring scheduled dumps

With `--metrics-file` dumpall writes the outcome of each run in the Prometheus
text format, for the textfile collector of the node-exporter (name the file
`*.prom`, outside the out-dir). It is written also when the run fails (invalid
flag values, `--strict`, api-server unreachable):

```text
dumpall_last_run_timestamp_seconds{out_dir="/srv/dump/prod",context="prod"} 1766138400
dumpall_last_run_success{out_dir="/srv/dump/prod",context="prod"} 1
dumpall_last_run_duration_seconds{out_dir="/srv/dump/prod",context="prod"} 4.2
dumpall_last_success_timestamp_seconds{out_dir="/srv/dump/prod",context="prod"} 1766138400
dumpall_resources_written{out_dir="/srv/dump/prod",context="prod"} 812
dumpall_unlisted_types{out_dir="/srv/dump/prod",context="prod"} 0
dumpall_resources{out_dir="/srv/dump/prod",context="prod",kind="Deployment.apps"} 31
```

(`# HELP` and `# TYPE` lines left out.) `out_dir` is the absolute path of the
out-dir: use a stable one, not one with a date in it. A failed run keeps
`dumpall_last_success_timestamp_seconds` of the previous file (same `out_dir`
and `context`; `0` if no run succeeded yet) and leaves out the counts.

Some failures write no file: unknown flags or arguments (cobra rejects them
before dumpall runs), a killed process (CronJob deadline). Alert on staleness
too, not only on failure:

```yaml
- alert: DumpallFailed
  expr: dumpall_last_run_success == 0
  for: 1h
- alert: DumpallStale
  expr: time() - dumpall_last_success_timestamp_seconds > 2 * 86400
- alert: DumpallMissing
  expr: absent(dumpall_last_run_timestamp_seconds)
  for: 1h
```

## See Changes

After running dumpall you can modify your cluster, or just wait some time.

Then you can compare the changes with your favorite diff tool. I like [Meld](https://meldmerge.org/):

```terminal
mv out out-1

dumpall

meld out-1 out
```

## Pre-Deploy

You use the [Rendered Manifests Pattern](https://guettli.github.io/kubenorm/rmp.html):
your desired state is a tree of YAML files in `zz_rendered/`, and your
favorite GitOps tool (Flux, Argo CD, Rancher Fleet, ...) applies it.

Now you want to know: what will happen when these files get applied. You could
use `kubectl diff -R -f zz_rendered`, but this requires permission to PATCH
resources. In many setups only the GitOps tool has that permission. Additionally, it
shows many differences that are not real differences (like tracking labels of
the GitOps tool).

You can see a clean diff like this. Dump the current state of exactly the
resources in `zz_rendered`, normalized with the same common config:

```bash
dumpall --read-resource-names-from ./zz_rendered --ignore-config-use-common -o current-state
```

Compare it with the desired state. `kubenorm diff` normalizes both sides again
and pairs resources by identity, so the file layout of `zz_rendered` does not
matter. Install kubenorm like dumpall
(`mise use --pin github:guettli/kubenorm@latest`):

```bash
kubenorm diff current-state ./zz_rendered
```

Your CI can create this output for each pull request, so you directly see what
will happen if you apply the changes. In most cases this is identical to the
change of `zz_rendered/` in the pull request. But sometimes things are
different, especially if you modify `ignoreDifferences` of Argo CD.

## Related

- [kubenorm](https://github.com/guettli/kubenorm) Normalize Kubernetes YAML files on disk (Rendered Manifests Pattern). The normalization engine of dumpall.
- [konmon](https://github.com/guettli/konmon) Kubernetes Condition Monitor: watch all resources, keep a history in SQLite, alert via Alertmanager.
- [korphan](https://github.com/guettli/korphan) Find orphaned Kubernetes resources — those managed by neither a controller nor a GitOps tool.
- [Thomas WOL: Working out Loud](https://github.com/guettli/wol) Articles, projects, and insights spanning various topics in software development.

## Feedback is welcome

Please create an issue if you have a question or a feature request.
