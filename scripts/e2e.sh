#!/usr/bin/env bash
# End-to-end test of dumpall against a real kube-apiserver. Needs no container
# runtime: etcd and kube-apiserver come from envtest (there is no kubelet, so
# no Pods).
#
# Besides the dump flags it checks the Pre-Deploy recipe of the README:
# applied manifests, dumped with --read-resource-names-from and the common
# config, must show no difference in `kubenorm diff` (kubenorm in the version
# of go.mod).
set -euo pipefail

k8s_version=${K8S_VERSION:-1.37.0}
repo=$(realpath "$(dirname "$0")/..")
manifests=$repo/scripts/testdata/files/e2e.yaml
work=$(mktemp -d)
etcd_pid='' apiserver_pid='' fresh_etcd_pid='' fresh_apiserver_pid='' target_etcd_pid='' target_apiserver_pid=''
cleanup() {
	# Stop the api-server before etcd, it waits for etcd while shutting down.
	for pid in "$apiserver_pid" "$fresh_apiserver_pid" "$target_apiserver_pid" "$etcd_pid" "$fresh_etcd_pid" "$target_etcd_pid"; do
		[ -z "$pid" ] || { kill "$pid"; wait "$pid"; } 2>/dev/null || true
	done
	rm -rf "$work"
}
trap cleanup EXIT

fail() {
	echo "FAIL: $*" >&2
	exit 1
}

bin=$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.2 use "$k8s_version" -p path)
go build -o "$work/dumpall" "$repo"
kubenorm_version=$(cd "$repo" && go list -m -f '{{.Version}}' github.com/guettli/kubenorm)
GOBIN=$work go install "github.com/guettli/kubenorm@$kubenorm_version"

openssl genrsa -out "$work/sa.key" 2048 2>/dev/null
echo "e2e-token,admin,admin,system:masters" >"$work/tokens.csv"
echo "e2e-limited-token,limited,limited" >>"$work/tokens.csv"

"$bin/etcd" --data-dir "$work/etcd" \
	--listen-client-urls http://127.0.0.1:23790 --advertise-client-urls http://127.0.0.1:23790 \
	--listen-peer-urls http://127.0.0.1:23800 >"$work/etcd.log" 2>&1 &
etcd_pid=$!

"$bin/kube-apiserver" --etcd-servers http://127.0.0.1:23790 \
	--bind-address 127.0.0.1 --secure-port 26443 --cert-dir "$work/certs" \
	--token-auth-file "$work/tokens.csv" --authorization-mode RBAC \
	--service-account-issuer https://kubernetes.default.svc \
	--service-account-key-file "$work/sa.key" --service-account-signing-key-file "$work/sa.key" \
	--service-cluster-ip-range 10.0.0.0/24 >"$work/apiserver.log" 2>&1 &
apiserver_pid=$!

export KUBECONFIG=$work/kubeconfig
cat >"$KUBECONFIG" <<-YAML
	apiVersion: v1
	kind: Config
	clusters: [{name: e2e, cluster: {server: "https://127.0.0.1:26443", insecure-skip-tls-verify: true}}, {name: fresh, cluster: {server: "https://127.0.0.1:26444", insecure-skip-tls-verify: true}}, {name: target, cluster: {server: "https://127.0.0.1:26445", insecure-skip-tls-verify: true}}]
	users: [{name: admin, user: {token: e2e-token}}, {name: limited, user: {token: e2e-limited-token}}]
	contexts: [{name: e2e, context: {cluster: e2e, user: admin}}, {name: limited, context: {cluster: e2e, user: limited}}, {name: fresh, context: {cluster: fresh, user: admin}}, {name: target, context: {cluster: target, user: admin}}]
	current-context: e2e
YAML
kubectl() { "$bin/kubectl" "$@"; }
dumpall() { "$work/dumpall" --quiet "$@"; }
kubenorm() { "$work/kubenorm" "$1" --no-config-discovery "${@:2}"; }

for _ in $(seq 60); do
	kubectl get --raw /readyz >/dev/null 2>&1 && break
	sleep 1
done
kubectl get --raw /readyz >/dev/null || { tail -20 "$work/apiserver.log"; exit 1; }

kubectl apply -f "$manifests" >/dev/null
# The first apply creates the CRD but not yet the Widget.
kubectl apply -f "$repo/scripts/testdata/files/widget.yaml" >/dev/null 2>&1 || true
kubectl wait --for condition=established crd/widgets.example.com >/dev/null
kubectl apply -f "$repo/scripts/testdata/files/widget.yaml" >/dev/null
# --save-config: the Secret gets the last-applied-configuration annotation,
# which contains the plaintext value.
kubectl create secret generic e2e-secret -n dumpall-e2e --from-literal=password=s3cret --save-config >/dev/null
secret_b64=$(printf s3cret | base64)

echo "--- secrets are skipped by default"
dumpall -o "$work/default"
[ ! -e "$work/default/dumpall-e2e/Secret" ] || fail "secrets dumped without --dump-secrets"
[ -f "$work/default/dumpall-e2e/ConfigMap/app-config.yaml" ] || fail "ConfigMap missing"

echo "--- --dump-secrets writes stringData"
dumpall -o "$work/raw" --dump-secrets
grep -q "password: s3cret" "$work/raw/dumpall-e2e/Secret/e2e-secret.yaml" || fail "secret value missing in stringData"
! grep -q "$secret_b64" "$work/raw/dumpall-e2e/Secret/e2e-secret.yaml" || fail "secret value still base64-encoded"
! grep -q "last-applied-configuration" "$work/raw/dumpall-e2e/Secret/e2e-secret.yaml" || fail "last-applied-configuration of Secret dumped"
[ "$(stat -c %a "$work/raw/dumpall-e2e/Secret/e2e-secret.yaml")" = 600 ] || fail "secret dump file not 0600"
[ "$(stat -c %a "$work/raw")" = 700 ] || fail "secret dump dir not 0700"

echo "--- secret: one Secret to stdout, with stringData"
"$work/dumpall" secret -n dumpall-e2e e2e-secret >"$work/one-secret.yaml" 2>/dev/null
grep -q "^  password: s3cret$" "$work/one-secret.yaml" || fail "secret: value missing in stringData"
! grep -q "$secret_b64\|uid:\|resourceVersion:\|last-applied-configuration" "$work/one-secret.yaml" ||
	fail "secret: base64 value, server-set field or last-applied annotation in the output"
"$work/dumpall" secret --base64 -n dumpall-e2e e2e-secret 2>/dev/null | grep -q "password: $secret_b64" || fail "secret --base64: value not base64"
! "$work/dumpall" secret -n dumpall-e2e e2e-secret no-such-secret >"$work/partial-secret.yaml" 2>"$work/partial-secret.log" ||
	fail "secret: a missing Secret did not fail"
grep -q 'no-such-secret' "$work/partial-secret.log" || fail "secret: the missing Secret is not named"
grep -q "name: e2e-secret" "$work/partial-secret.yaml" || fail "secret: the found Secret is not written when another is missing"
cp "$KUBECONFIG" "$work/ns-kubeconfig"
kubectl --kubeconfig "$work/ns-kubeconfig" config set-context e2e --namespace dumpall-e2e >/dev/null
"$work/dumpall" --kubeconfig "$work/ns-kubeconfig" secret e2e-secret 2>"$work/ns-secret.log" | grep -q "^  password: s3cret$" ||
	fail "secret: the namespace of the kubeconfig context is not used"
grep -q 'Using namespace "dumpall-e2e"' "$work/ns-secret.log" || fail "secret: the namespace of the context is not announced"

echo "--- --sops-age-recipient encrypts Secrets, unchanged ones keep their file"
age_keygen() { go run filippo.io/age/cmd/age-keygen@v1.3.1 "$@"; }
age_keygen -o "$work/age.key" 2>/dev/null
recipient=$(age_keygen -y "$work/age.key")
enc_secret=dumpall-e2e/Secret/e2e-secret.yaml
dumpall -o "$work/enc" --dump-secrets --sops-age-recipient "$recipient"
grep -q 'ENC\[AES256_GCM' "$work/enc/$enc_secret" || fail "secret not encrypted"
! grep -q s3cret "$work/enc/$enc_secret" || fail "plaintext secret value in the encrypted dump"
grep -q "name: e2e-secret" "$work/enc/$enc_secret" || fail "metadata of the encrypted secret not readable"
cp "$work/enc/$enc_secret" "$work/enc-first.yaml"
dumpall -o "$work/enc" --clean-out-dir --dump-secrets --sops-age-recipient "$recipient"
cmp -s "$work/enc-first.yaml" "$work/enc/$enc_secret" || fail "unchanged secret was encrypted again"
SOPS_AGE_KEY_FILE="$work/age.key" "$work/dumpall" diff -s --kind Secret -n dumpall-e2e "$work/enc" >"$work/encdiff.log" 2>&1 \
	|| { cat "$work/encdiff.log"; fail "diff -s against the encrypted dump found differences"; }
kubectl patch secret e2e-secret -n dumpall-e2e -p '{"stringData":{"password":"changed"}}' >/dev/null
dumpall -o "$work/enc" --clean-out-dir --dump-secrets --sops-age-recipient "$recipient"
! cmp -s "$work/enc-first.yaml" "$work/enc/$enc_secret" || fail "changed secret kept its old encrypted file"
kubectl patch secret e2e-secret -n dumpall-e2e -p '{"stringData":{"password":"s3cret"}}' >/dev/null

echo "--- --backup: Secrets encrypted, strict, no normalization"
! dumpall --backup -o "$work/backup-plain" 2>"$work/backup-plain.log" || fail "--backup without encryption accepted"
grep -q 'Secrets must be encrypted' "$work/backup-plain.log" || { cat "$work/backup-plain.log"; fail "--backup: unexpected error"; }
[ ! -e "$work/backup-plain" ] || fail "--backup without encryption wrote a dump"
! dumpall --backup --sops-age-recipient "$recipient" --skip-owned -o "$work/backup-owned" 2>/dev/null || fail "--backup --skip-owned accepted"
! dumpall --backup --sops-age-recipient "$recipient" --ignore-config-use-common -o "$work/backup-common" 2>/dev/null ||
	fail "--backup --ignore-config-use-common accepted"
dumpall --backup --sops-age-recipient "$recipient" -o "$work/backup"
grep -q 'ENC\[AES256_GCM' "$work/backup/$enc_secret" || fail "--backup: secret not encrypted"
grep -q '^backup: true$' "$work/backup/_dumpall_meta.yaml" || fail "--backup not recorded in _dumpall_meta.yaml"

echo "--- --sealed-secrets-cert writes SealedSecrets, unchanged ones keep their file"
sealed_version=$(cd "$repo" && go list -m -f '{{.Version}}' github.com/bitnami/sealed-secrets)
kubeseal() { go run "github.com/bitnami/sealed-secrets/cmd/kubeseal@$sealed_version" "$@"; }
openssl req -x509 -newkey rsa:4096 -nodes -days 1 -subj /CN=sealed-secret \
	-keyout "$work/sealed.key" -out "$work/sealed.crt" 2>/dev/null
# A Secret the controller created from a SealedSecret: the SealedSecret is
# the source, the Secret is not sealed again. (No garbage collector runs.)
kubectl create secret generic from-sealed -n dumpall-e2e --from-literal=password=owned-value --dry-run=client -o json |
	jq '.metadata.ownerReferences=[{apiVersion:"bitnami.com/v1alpha1",kind:"SealedSecret",name:"from-sealed",uid:"00000000-0000-0000-0000-000000000001",controller:true}]' |
	kubectl create -f - >/dev/null
# In patch mode (or with skip-set-owner-references) the controller sets no
# owner reference: a SealedSecret of the same name counts, too.
kubectl apply -f "$(go env GOMODCACHE)/github.com/bitnami/sealed-secrets@$sealed_version/helm/sealed-secrets/crds/bitnami.com_sealedsecrets.yaml" >/dev/null
kubectl wait --for condition=established crd/sealedsecrets.bitnami.com >/dev/null
kubectl apply -f - >/dev/null <<-YAML
	apiVersion: bitnami.com/v1alpha1
	kind: SealedSecret
	metadata: {name: same-name, namespace: dumpall-e2e}
	spec: {encryptedData: {password: AgB=}}
YAML
kubectl create secret generic same-name -n dumpall-e2e --from-literal=password=same-name-value >/dev/null
sealed_secret=dumpall-e2e/Secret/e2e-secret.yaml
dumpall -o "$work/sealed" --dump-secrets --sealed-secrets-cert "$work/sealed.crt"
grep -q "kind: SealedSecret" "$work/sealed/$sealed_secret" || fail "secret not sealed"
! grep -rq -e s3cret -e owned-value -e same-name-value -e "$secret_b64" "$work/sealed" || fail "plaintext secret value in the sealed dump"
[ ! -e "$work/sealed/dumpall-e2e/Secret/from-sealed.yaml" ] || fail "Secret owned by a SealedSecret was sealed"
[ ! -e "$work/sealed/dumpall-e2e/Secret/same-name.yaml" ] || fail "Secret of a SealedSecret without owner reference was sealed"
[ -f "$work/sealed/dumpall-e2e/bitnami.com_SealedSecret/same-name.yaml" ] || fail "SealedSecret of the cluster missing"
kubeseal --recovery-unseal --recovery-private-key "$work/sealed.key" -o yaml <"$work/sealed/$sealed_secret" |
	grep -q "password: $secret_b64" || fail "kubeseal can't unseal the SealedSecret"
cp "$work/sealed/$sealed_secret" "$work/sealed-first.yaml"
dumpall -o "$work/sealed" --clean-out-dir --dump-secrets --sealed-secrets-cert "$work/sealed.crt"
cmp -s "$work/sealed-first.yaml" "$work/sealed/$sealed_secret" || fail "unchanged secret was sealed again"
"$work/dumpall" diff -s --sealed-secrets-key "$work/sealed.key" --kind Secret -n dumpall-e2e "$work/sealed" >"$work/sealeddiff.log" 2>&1 \
	|| { cat "$work/sealeddiff.log"; fail "diff -s against the sealed dump found differences"; }
"$work/dumpall" diff --kind Secret -n dumpall-e2e "$work/sealed" >"$work/sealeddiff.log" 2>&1 \
	|| { cat "$work/sealeddiff.log"; fail "diff (redacted) against the sealed dump found differences"; }
# The dump applies as is (the CRD is enough, there is no controller).
kubectl apply --server-side --dry-run=server -f "$work/sealed/$sealed_secret" >/dev/null || fail "kubectl can't apply the SealedSecret"
kubectl patch secret e2e-secret -n dumpall-e2e -p '{"stringData":{"password":"changed"}}' >/dev/null
dumpall -o "$work/sealed" --clean-out-dir --dump-secrets --sealed-secrets-cert "$work/sealed.crt"
! cmp -s "$work/sealed-first.yaml" "$work/sealed/$sealed_secret" || fail "changed secret kept its old sealed file"
kubectl patch secret e2e-secret -n dumpall-e2e -p '{"stringData":{"password":"s3cret"}}' >/dev/null
kubectl delete secret from-sealed same-name -n dumpall-e2e >/dev/null
kubectl delete crd sealedsecrets.bitnami.com >/dev/null

echo "--- --dump-secrets --secrets-as-stringdata=false"
dumpall -o "$work/raw-b64" --dump-secrets --secrets-as-stringdata=false
grep -q "password: $secret_b64" "$work/raw-b64/dumpall-e2e/Secret/e2e-secret.yaml" || fail "base64 secret value missing"

echo "--- --namespaces and --name-regex"
dumpall -o "$work/filtered" --namespaces dumpall-e2e --name-regex '^app-config$'
count=$(find "$work/filtered" -type f ! -name _dumpall_meta.yaml | wc -l)
[ "$count" = 1 ] || { find "$work/filtered" -type f; fail "want 1 file, got $count"; }
meta=$work/filtered/_dumpall_meta.yaml
grep -q '^resourceCount: 1$' "$meta" || { cat "$meta"; fail "resourceCount not in _dumpall_meta.yaml"; }
grep -q '^    ConfigMap: 1$' "$meta" || { cat "$meta"; fail "counts per kind not in _dumpall_meta.yaml"; }
grep -q '^serverVersion: v1\.' "$meta" || { cat "$meta"; fail "serverVersion not in _dumpall_meta.yaml"; }
grep -q '^context: e2e$' "$meta" || { cat "$meta"; fail "context not in _dumpall_meta.yaml"; }
grep -q '^    name-regex: \^app-config\$$' "$meta" || { cat "$meta"; fail "flags not in _dumpall_meta.yaml"; }
! grep -q '^    \(quiet\|out-dir\):' "$meta" || { cat "$meta"; fail "flags that do not change the dump recorded"; }

echo "--- --metrics-file"
prom=$work/metrics/dumpall.prom
mkdir -p "$work/metrics"
dumpall -o "$work/metrics-dump" -n dumpall-e2e --kind ConfigMap --metrics-file "$prom"
grep -q '^dumpall_last_run_success{out_dir=".*",context="e2e"} 1$' "$prom" || { cat "$prom"; fail "--metrics-file: success missing"; }
grep -q '^dumpall_resources{.*,kind="ConfigMap"} [1-9]' "$prom" || { cat "$prom"; fail "--metrics-file: counts per kind missing"; }
last_success=$(grep '^dumpall_last_success_timestamp_seconds' "$prom")
! dumpall -o "$work/metrics-dump" --metrics-file "$prom" 2>/dev/null || fail "test setup: dump into an existing dir succeeded"
grep -q '^dumpall_last_run_success{.*} 0$' "$prom" || { cat "$prom"; fail "--metrics-file: failed run not recorded"; }
grep -qxF "$last_success" "$prom" || { cat "$prom"; fail "--metrics-file: last success not kept after a failed run"; }
! dumpall -o "$work/metrics-in-out" --metrics-file "$work/metrics-in-out/dumpall.prom" 2>/dev/null || fail "--metrics-file in the out-dir accepted"
[ ! -e "$work/metrics-in-out" ] || fail "--metrics-file in the out-dir: dump written"

echo "--- --exclude-namespaces"
dumpall -o "$work/excluded" --exclude-namespaces 'dumpall-*' >"$work/excluded.log" 2>&1
! grep . "$work/excluded.log" || fail "--exclude-namespaces skipped resources (log above)"
[ ! -e "$work/excluded/dumpall-e2e" ] || fail "excluded namespace dumped"
[ ! -e "$work/excluded/_cluster/Namespace/dumpall-e2e.yaml" ] || fail "excluded Namespace object dumped"
[ -f "$work/excluded/default/Service/kubernetes.yaml" ] || fail "other namespaces missing"

echo "--- a dump that matches no resource writes only the metadata"
dumpall -o "$work/empty" --kind ConfigMap --name-regex '^no-such-name$'
[ "$(find "$work/empty" -type f)" = "$work/empty/_dumpall_meta.yaml" ] || fail "empty dump: want only _dumpall_meta.yaml"

echo "--- --kind"
dumpall -o "$work/kind" --kind ConfigMap --namespaces dumpall-e2e
other=$(find "$work/kind" -type f ! -name _dumpall_meta.yaml ! -path '*/ConfigMap/*')
[ -z "$other" ] || fail "--kind ConfigMap dumped: $other"

echo "--- --selector and the exclude label"
kubectl create configmap labeled-web -n dumpall-e2e --from-literal=a=b >/dev/null
kubectl label configmap labeled-web -n dumpall-e2e tier=web >/dev/null
kubectl create configmap labeled-excluded -n dumpall-e2e --from-literal=a=b >/dev/null
kubectl label configmap labeled-excluded -n dumpall-e2e tier=web dumpall.guettli.github.io/exclude=true >/dev/null
dumpall -o "$work/selector" -n dumpall-e2e -l tier=web
files=$(cd "$work/selector" && find . -type f ! -name _dumpall_meta.yaml | sort)
[ "$files" = "./dumpall-e2e/ConfigMap/labeled-web.yaml" ] || fail "-l tier=web: want only labeled-web, got: $files"
dumpall -o "$work/exclude-label" -n dumpall-e2e --kind ConfigMap
[ -f "$work/exclude-label/dumpall-e2e/ConfigMap/labeled-web.yaml" ] || fail "exclude label: labeled-web missing"
[ ! -e "$work/exclude-label/dumpall-e2e/ConfigMap/labeled-excluded.yaml" ] || fail "resource with the exclude label dumped"
! dumpall -o "$work/bad-selector" -l 'tier in (' 2>/dev/null || fail "invalid --selector accepted"
dumpall -o "$work/full-for-selector" -n dumpall-e2e --kind ConfigMap
"$work/dumpall" diff -l tier=web -n dumpall-e2e "$work/full-for-selector" >"$work/selector-diff.out" 2>"$work/selector-diff.log" ||
	{ cat "$work/selector-diff.out" "$work/selector-diff.log"; fail "diff -l against a full dump found differences"; }
grep -q -- '--selector: labels do not match' "$work/selector-diff.log" || { cat "$work/selector-diff.log"; fail "diff -l: selector not in the skip summary"; }
# A dump that holds a resource with the exclude label (an older dumpall,
# or labeled by hand): no "deleted from cluster" difference.
kubectl get configmap labeled-excluded -n dumpall-e2e -o yaml >"$work/full-for-selector/dumpall-e2e/ConfigMap/labeled-excluded.yaml"
"$work/dumpall" diff -n dumpall-e2e --kind ConfigMap "$work/full-for-selector" >"$work/exclude-diff.out" 2>"$work/exclude-diff.log" ||
	{ cat "$work/exclude-diff.out" "$work/exclude-diff.log"; fail "diff: a resource with the exclude label shown as difference"; }
kubectl delete configmap labeled-web labeled-excluded -n dumpall-e2e >/dev/null

echo "--- --kubeconfig and --context"
# current-context points to a dead server, so only --context reaches the cluster.
cat >"$work/multi-kubeconfig" <<-YAML
	apiVersion: v1
	kind: Config
	clusters:
	- {name: e2e, cluster: {server: "https://127.0.0.1:26443", insecure-skip-tls-verify: true}}
	- {name: dead, cluster: {server: "https://127.0.0.1:1"}}
	users: [{name: admin, user: {token: e2e-token}}]
	contexts:
	- {name: e2e, context: {cluster: e2e, user: admin}}
	- {name: dead, context: {cluster: dead, user: admin}}
	current-context: dead
YAML
"$work/dumpall" --kubeconfig "$work/multi-kubeconfig" --context e2e -o "$work/context" \
	--kind ConfigMap --namespaces dumpall-e2e >/dev/null 2>"$work/context.log" || fail "--context e2e failed"
grep -q 'Using context "e2e"' "$work/context.log" || { cat "$work/context.log"; fail "context not reported"; }
[ -f "$work/context/dumpall-e2e/ConfigMap/app-config.yaml" ] || fail "--context dumped nothing"
! dumpall --kubeconfig "$work/multi-kubeconfig" -o "$work/dead" 2>"$work/dead.log" || fail "current-context dead was not used"
grep -q '127.0.0.1:1' "$work/dead.log" || { cat "$work/dead.log"; fail "dead: unexpected error"; }
! dumpall --context no-such-context -o "$work/nosuch" 2>"$work/nosuch.log" || fail "unknown --context accepted"
grep -q 'context "no-such-context" does not exist' "$work/nosuch.log" || { cat "$work/nosuch.log"; fail "nosuch: unexpected error"; }
echo "--- diff announces the context although quiet"
dumpall --kubeconfig "$work/multi-kubeconfig" --context e2e diff --kind ConfigMap -n dumpall-e2e "$work/context" \
	>/dev/null 2>"$work/diffctx.log" || true
grep -q 'Using context "e2e"' "$work/diffctx.log" || { cat "$work/diffctx.log"; fail "diff did not announce the context"; }

echo "--- hand-written EndpointSlices are dumped, generated ones not"
for name in manual generated; do
	kubectl apply -f - >/dev/null <<-YAML
		apiVersion: discovery.k8s.io/v1
		kind: EndpointSlice
		metadata:
		  name: $name
		  namespace: dumpall-e2e
		  labels:
		    kubernetes.io/service-name: $name
		    $([ $name = generated ] && echo "endpointslice.kubernetes.io/managed-by: endpointslice-controller.k8s.io")
		addressType: IPv4
		endpoints:
		- addresses: [10.0.0.10]
	YAML
done
dumpall -o "$work/slices" --namespaces dumpall-e2e --kind EndpointSlice
[ -f "$work/slices/dumpall-e2e/discovery.k8s.io_EndpointSlice/manual.yaml" ] || fail "hand-written EndpointSlice missing"
[ ! -e "$work/slices/dumpall-e2e/discovery.k8s.io_EndpointSlice/generated.yaml" ] || fail "generated EndpointSlice dumped"
# --selector is joined with the built-in selector of EndpointSlices.
dumpall -o "$work/slices-l" --namespaces dumpall-e2e --kind EndpointSlice -l kubernetes.io/service-name
[ -f "$work/slices-l/dumpall-e2e/discovery.k8s.io_EndpointSlice/manual.yaml" ] || fail "-l: hand-written EndpointSlice missing"
[ ! -e "$work/slices-l/dumpall-e2e/discovery.k8s.io_EndpointSlice/generated.yaml" ] || fail "-l: generated EndpointSlice dumped"
kubectl get endpointslice -n default kubernetes >/dev/null || fail "test setup: api-server created no EndpointSlice default/kubernetes"
dumpall -o "$work/slices-default" --namespaces default --kind EndpointSlice
[ ! -e "$work/slices-default/default/discovery.k8s.io_EndpointSlice/kubernetes.yaml" ] || fail "EndpointSlice default/kubernetes (api-server) dumped"

echo "--- hand-written Endpoints are dumped, generated ones not"
kubectl apply -f - >/dev/null <<-YAML
	apiVersion: v1
	kind: Service
	metadata:
	  name: with-selector
	  namespace: dumpall-e2e
	spec:
	  selector:
	    app: with-selector
	  ports:
	  - port: 80
	---
	apiVersion: v1
	kind: Service
	metadata:
	  name: external-db
	  namespace: dumpall-e2e
	spec:
	  ports:
	  - port: 5432
	---
	apiVersion: v1
	kind: Service
	metadata:
	  name: labeled
	  namespace: dumpall-e2e
	spec:
	  ports:
	  - port: 80
YAML
# envtest runs no controllers, so write the "generated" Endpoints by hand:
# with-selector belongs to a Service with selector (clusters before 1.33),
# labeled carries the label of the endpoints controller (1.33+).
for name in with-selector external-db labeled; do
	kubectl apply -f - 2>&1 >/dev/null <<-YAML | grep -v 'Endpoints is deprecated' || true
		apiVersion: v1
		kind: Endpoints
		metadata:
		  name: $name
		  namespace: dumpall-e2e
		  $([ $name = labeled ] && echo "labels: {endpoints.kubernetes.io/managed-by: endpoint-controller}")
		subsets:
		- addresses:
		  - ip: 10.0.0.11
		  ports:
		  - port: 5432
	YAML
done
dumpall -o "$work/endpoints" --kind Endpoints 2>"$work/endpoints.log"
! grep -i 'deprecated' "$work/endpoints.log" || fail "deprecation warning of v1 Endpoints printed"
ep="$work/endpoints/dumpall-e2e/Endpoints"
[ -f "$ep/external-db.yaml" ] || fail "Endpoints of a Service without selector missing"
[ ! -e "$ep/with-selector.yaml" ] || fail "Endpoints of a Service with selector dumped"
[ ! -e "$ep/labeled.yaml" ] || fail "Endpoints labeled by the endpoints controller dumped"
[ ! -e "$work/endpoints/default/Endpoints/kubernetes.yaml" ] || fail "default/kubernetes Endpoints dumped"
dumpall -o "$work/endpoints-excl" --kind Endpoints --exclude-namespaces 'kube-*'
[ -f "$work/endpoints-excl/dumpall-e2e/Endpoints/external-db.yaml" ] || fail "--exclude-namespaces: hand-written Endpoints missing"
[ ! -e "$work/endpoints-excl/dumpall-e2e/Endpoints/with-selector.yaml" ] || fail "--exclude-namespaces: generated Endpoints dumped"

echo "--- quantities in custom resources are canonical (CRDs of the cluster)"
dumpall -o "$work/cr" --namespaces dumpall-e2e --kind Widget
grep -q 'size: 2Gi' "$work/cr/dumpall-e2e/example.com_Widget/w.yaml" || fail "CR quantity from the api-server not canonical"

echo "--- --include-related: cluster-scoped resources the namespace needs"
kubectl apply -f - >/dev/null <<-YAML
	apiVersion: rbac.authorization.k8s.io/v1
	kind: ClusterRole
	metadata: {name: e2e-reader}
	rules: [{apiGroups: [""], resources: [configmaps], verbs: [get]}]
	---
	apiVersion: rbac.authorization.k8s.io/v1
	kind: ClusterRole
	metadata: {name: e2e-operator}
	rules: [{apiGroups: [""], resources: [pods], verbs: [list]}]
	---
	apiVersion: rbac.authorization.k8s.io/v1
	kind: RoleBinding
	metadata: {name: e2e-reader, namespace: dumpall-e2e}
	roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: e2e-reader}
	subjects: [{kind: ServiceAccount, name: default, namespace: dumpall-e2e}]
	---
	apiVersion: v1
	kind: ServiceAccount
	metadata: {name: e2e-operator, namespace: dumpall-e2e}
	---
	apiVersion: rbac.authorization.k8s.io/v1
	kind: ClusterRoleBinding
	metadata: {name: e2e-operator}
	roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: e2e-operator}
	subjects: [{kind: ServiceAccount, name: e2e-operator, namespace: dumpall-e2e}]
	---
	apiVersion: storage.k8s.io/v1
	kind: StorageClass
	metadata: {name: e2e-fast}
	provisioner: example.com/none
	---
	apiVersion: v1
	kind: PersistentVolumeClaim
	metadata: {name: e2e-data, namespace: dumpall-e2e}
	spec: {storageClassName: e2e-fast, accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
	---
	apiVersion: scheduling.k8s.io/v1
	kind: PriorityClass
	metadata: {name: e2e-high}
	value: 1000
	---
	apiVersion: batch/v1
	kind: CronJob
	metadata: {name: e2e-prio, namespace: dumpall-e2e}
	spec:
	  schedule: "0 0 1 1 *"
	  jobTemplate: {spec: {template: {spec: {priorityClassName: e2e-high, restartPolicy: Never, containers: [{name: c, image: busybox}]}}}}
YAML
dumpall -o "$work/no-related" -n dumpall-e2e
[ ! -e "$work/no-related/_cluster/apiextensions.k8s.io_CustomResourceDefinition" ] || fail "-n without --include-related dumped CRDs"
dumpall -o "$work/related" -n dumpall-e2e --include-related
for f in apiextensions.k8s.io_CustomResourceDefinition/widgets.example.com rbac.authorization.k8s.io_ClusterRole/e2e-reader \
	rbac.authorization.k8s.io_ClusterRole/e2e-operator rbac.authorization.k8s.io_ClusterRoleBinding/e2e-operator \
	storage.k8s.io_StorageClass/e2e-fast scheduling.k8s.io_PriorityClass/e2e-high Namespace/dumpall-e2e; do
	[ -f "$work/related/_cluster/$f.yaml" ] || { find "$work/related/_cluster" -type f; fail "--include-related: _cluster/$f.yaml missing"; }
done
other=$(find "$work/related/_cluster" -type f -name '*.yaml' | grep -v -e e2e -e widgets.example.com || true)
[ -z "$other" ] || fail "--include-related dumped unrelated resources: $other"
grep -q '^    CustomResourceDefinition.apiextensions.k8s.io: 1$' "$work/related/_dumpall_meta.yaml" ||
	{ cat "$work/related/_dumpall_meta.yaml"; fail "--include-related: related resources not counted"; }
dumpall -o "$work/related-kind" --kind ConfigMap -n dumpall-e2e --include-related
[ -f "$work/related-kind/_cluster/Namespace/dumpall-e2e.yaml" ] || fail "--include-related --kind: Namespace object missing"
# Without a selection filter everything is dumped already: no collision.
dumpall -o "$work/related-all" --include-related
kubectl label clusterrole e2e-reader dumpall.guettli.github.io/exclude=true >/dev/null
dumpall -o "$work/related-excluded" -n dumpall-e2e --include-related
[ ! -e "$work/related-excluded/_cluster/rbac.authorization.k8s.io_ClusterRole/e2e-reader.yaml" ] || fail "--include-related ignored the exclude label"
kubectl delete cronjob e2e-prio -n dumpall-e2e >/dev/null
# No controller removes the kubernetes.io/pvc-protection finalizer.
kubectl patch pvc e2e-data -n dumpall-e2e --type merge -p '{"metadata":{"finalizers":null}}' >/dev/null
kubectl delete pvc e2e-data -n dumpall-e2e --wait=false >/dev/null
kubectl delete rolebinding e2e-reader -n dumpall-e2e >/dev/null
kubectl delete serviceaccount e2e-operator -n dumpall-e2e >/dev/null
kubectl delete clusterrolebinding e2e-operator >/dev/null
kubectl delete clusterrole e2e-reader e2e-operator >/dev/null
kubectl delete storageclass e2e-fast >/dev/null
kubectl delete priorityclass e2e-high >/dev/null

echo "--- --read-yaml-from is normalized like kubenorm norm (CRD quantities)"
dumpall -o "$work/files" --ignore-config-use-common --read-yaml-from "$repo/scripts/testdata/files"
grep -q 'size: 2Gi' "$work/files/dumpall-e2e/example.com_Widget/w.yaml" || fail "CRD quantity not canonical"
kubenorm norm --check "$work/files" || fail "--read-yaml-from output is not normalized"

echo "--- the common config output is normalized for kubenorm"
dumpall -o "$work/common" --ignore-config-use-common
kubenorm norm --check "$work/common" || fail "dumpall output is not normalized (kubenorm $kubenorm_version)"

echo "--- Pre-Deploy: cluster state equals the applied manifests"
dumpall -o "$work/current" --ignore-config-use-common --read-resource-names-from "$manifests"
kubenorm diff "$work/current" "$manifests" || fail "cluster state differs from $manifests (diff above)"

echo "--- two resources mapping to the same file are an error"
kubectl create clusterrole 'e2e:x' --verb get --resource pods >/dev/null
kubectl create clusterrole 'e2e_x' --verb get --resource pods >/dev/null
if dumpall -o "$work/collide" --kind ClusterRole --name-regex '^e2e.x$' 2>"$work/collide.log"; then
	fail "dump with colliding file names succeeded"
fi
grep -q 'two resources map to the same file' "$work/collide.log" || { cat "$work/collide.log"; fail "unexpected error"; }
kubectl delete clusterrole 'e2e:x' 'e2e_x' >/dev/null

echo "--- resource types that cannot be listed: warning, --strict, --allow-unlisted"
# The user limited may list the core group only, every other type is forbidden.
kubectl create clusterrole e2e-core-reader --verb list --resource '*' >/dev/null
kubectl create clusterrolebinding e2e-core-reader --clusterrole e2e-core-reader --user limited >/dev/null
dumpall --context limited -o "$work/limited" 2>"$work/limited.log" || { cat "$work/limited.log"; fail "dump without --strict failed"; }
grep -q '^  deployments.apps: ' "$work/limited.log" || { cat "$work/limited.log"; fail "forbidden type not reported"; }
[ -f "$work/limited/dumpall-e2e/ConfigMap/app-config.yaml" ] || fail "limited: core resources missing"
if dumpall --context limited --strict -o "$work/limited-strict" 2>"$work/limited-strict.log"; then
	fail "--strict succeeded although types could not be listed"
fi
grep -q 'Error: --strict: ' "$work/limited-strict.log" || { cat "$work/limited-strict.log"; fail "--strict: unexpected error"; }
[ -f "$work/limited-strict/_dumpall_meta.yaml" ] || fail "--strict: the dump was not written"
"$work/dumpall" --context limited --strict --allow-unlisted '*.*' -o "$work/limited-allowed" 2>"$work/limited-allowed.log" >/dev/null ||
	{ cat "$work/limited-allowed.log"; fail "--allow-unlisted '*.*' did not allow the non-core types"; }
grep -q '(allowed by --allow-unlisted)' "$work/limited-allowed.log" || fail "allowed types not reported"
dumpall --context limited --strict --allow-unlisted '*.*' -o "$work/limited-quiet" 2>"$work/limited-quiet.log" || fail "--quiet --allow-unlisted failed"
[ ! -s "$work/limited-quiet.log" ] || { cat "$work/limited-quiet.log"; fail "--quiet printed allowed types"; }
grep -q '^ *- deployments.apps$' "$work/limited/_dumpall_meta.yaml" || { cat "$work/limited/_dumpall_meta.yaml"; fail "unlisted types not in _dumpall_meta.yaml"; }
echo "--- diff: a type the cluster side cannot list is not 'deleted from cluster'"
dumpall -o "$work/full" -n dumpall-e2e
[ -f "$work/full/dumpall-e2e/apps_Deployment/app.yaml" ] || fail "test setup: no Deployment in the full dump"
dumpall --context limited diff -n dumpall-e2e "$work/full" >"$work/limited-diff.out" 2>"$work/limited-diff.log" ||
	{ cat "$work/limited-diff.out" "$work/limited-diff.log"; fail "diff with unlisted types found differences"; }
grep -q 'type could not be listed from the cluster' "$work/limited-diff.log" || { cat "$work/limited-diff.log"; fail "diff: unlisted types not in the skip summary"; }
if dumpall --context limited diff --strict -n dumpall-e2e "$work/full" >/dev/null 2>"$work/limited-diff-strict.log"; then
	fail "diff --strict succeeded although types could not be listed"
fi
grep -q -- '--strict: ' "$work/limited-diff-strict.log" || { cat "$work/limited-diff-strict.log"; fail "diff --strict: unexpected error"; }
dumpall --context limited diff --strict --allow-unlisted '*.*' -n dumpall-e2e "$work/full" >/dev/null 2>&1 ||
	fail "diff --strict --allow-unlisted '*.*' failed"
echo "--- diff: a type the local dump lacks is not 'added' on the cluster"
# The cluster lists all types, the local dump only the core group: no difference.
dumpall diff -n dumpall-e2e "$work/limited" >"$work/reverse-diff.out" 2>"$work/reverse-diff.log" ||
	{ cat "$work/reverse-diff.out" "$work/reverse-diff.log"; fail "diff: types the local dump lacks shown as differences"; }
grep -q 'type could not be listed when the local dump was taken' "$work/reverse-diff.log" || { cat "$work/reverse-diff.log"; fail "diff: local unlisted types not in the skip summary"; }
if dumpall --strict --allow-unlisted '[' -o "$work/badglob" 2>/dev/null; then
	fail "invalid --allow-unlisted glob accepted"
fi

echo "--- a broken aggregated API fails only its group"
kubectl apply -f - >/dev/null <<-YAML
	apiVersion: apiregistration.k8s.io/v1
	kind: APIService
	metadata:
	  name: v1.broken.example.com
	spec:
	  group: broken.example.com
	  version: v1
	  service: {namespace: default, name: does-not-exist}
	  groupPriorityMinimum: 100
	  versionPriority: 100
	  insecureSkipTLSVerify: true
YAML
dumpall -o "$work/broken" 2>"$work/broken.log" || { cat "$work/broken.log"; fail "broken aggregated API failed the dump"; }
grep -q '^  \*\.broken\.example\.com: ' "$work/broken.log" || { cat "$work/broken.log"; fail "failed discovery not reported"; }
[ -f "$work/broken/dumpall-e2e/ConfigMap/app-config.yaml" ] || fail "broken aggregated API: other resources missing"
! dumpall --strict -o "$work/broken-strict" 2>/dev/null || fail "--strict ignored the failed discovery"
dumpall --strict --allow-unlisted '*.broken.example.com' -o "$work/broken-allowed" ||
	fail "--allow-unlisted '*.broken.example.com' did not allow the failed group"
kubectl delete apiservice v1.broken.example.com >/dev/null

echo "--- examples/cronjob is valid"
kubectl apply --server-side -f "$repo/examples/cronjob/dumpall.yaml" >/dev/null || fail "examples/cronjob/dumpall.yaml does not apply"
kubectl auth can-i list secrets --as system:serviceaccount:dumpall:dumpall >/dev/null || fail "example ClusterRole cannot list"
! kubectl auth can-i delete configmaps --as system:serviceaccount:dumpall:dumpall >/dev/null || fail "example ClusterRole is not read-only"
kubectl delete -f "$repo/examples/cronjob/dumpall.yaml" --wait=false >/dev/null

echo "--- render: restore a --backup dump"
# Owned state (an operator's Secret, a CA, ...) is kept, derived objects
# (ControllerRevisions, Pods, ...) are left out.
kubectl create configmap owned-by-controller -n dumpall-e2e --from-literal=a=b --dry-run=client -o json |
	jq '.metadata.ownerReferences=[{apiVersion:"apps/v1",kind:"Deployment",name:"app",uid:"00000000-0000-0000-0000-000000000002",controller:true}]' |
	kubectl create -f - >/dev/null
kubectl create -f - >/dev/null <<-YAML
	apiVersion: apps/v1
	kind: ControllerRevision
	metadata:
	  name: owned-by-statefulset
	  namespace: dumpall-e2e
	  ownerReferences: [{apiVersion: apps/v1, kind: StatefulSet, name: db, uid: 00000000-0000-0000-0000-000000000003, controller: true}]
	revision: 1
	data: {}
YAML
# GitOps and the distribution deploy these again: left out by default.
kubectl create configmap owned-by-flux -n dumpall-e2e --from-literal=a=b --dry-run=client -o yaml |
	kubectl label --local -f - -o yaml kustomize.toolkit.fluxcd.io/name=apps kustomize.toolkit.fluxcd.io/namespace=flux-system |
	kubectl create -f - >/dev/null
kubectl create configmap owned-by-k3s -n dumpall-e2e --from-literal=a=b --dry-run=client -o yaml |
	kubectl annotate --local -f - -o yaml 'objectset.rio.cattle.io/owner-gvk=k3s.cattle.io/v1, Kind=Addon' |
	kubectl create -f - >/dev/null
# restore adds the imagePullSecrets to a default ServiceAccount that exists.
kubectl create serviceaccount default -n dumpall-e2e --dry-run=client -o yaml | kubectl apply -f - >/dev/null 2>&1 || true
kubectl patch serviceaccount default -n dumpall-e2e --type merge -p '{"imagePullSecrets":[{"name":"regcred"}]}' >/dev/null
dumpall --backup --sops-age-recipient "$recipient" -o "$work/restore"
! "$work/dumpall" render "$work/restore" >/dev/null 2>"$work/render-nokey.log" || fail "render decrypted without age key"
grep -q 'sops decrypt' "$work/render-nokey.log" || { cat "$work/render-nokey.log"; fail "render without key: unexpected error"; }
render() { SOPS_AGE_KEY_FILE="$work/age.key" "$work/dumpall" render "$@"; }
render --crds-only "$work/restore" >"$work/crds.yaml" 2>/dev/null
[ "$(grep '^kind: ' "$work/crds.yaml" | sort -u)" = "kind: CustomResourceDefinition" ] || fail "--crds-only: not only CRDs"
render --skip-crds "$work/restore" >"$work/rest.yaml" 2>"$work/render.log" || { cat "$work/render.log"; fail "render failed"; }
grep -q '^Rendered [0-9]* resources' "$work/render.log" || { cat "$work/render.log"; fail "render: no summary"; }
grep -q 'created by its controller' "$work/render.log" || { cat "$work/render.log"; fail "render: owned ControllerRevision not counted"; }
! grep -q 'name: owned-by-statefulset' "$work/rest.yaml" || fail "render: owned ControllerRevision rendered"
grep -q 'name: owned-by-controller' "$work/rest.yaml" || fail "render: owned ConfigMap (state) left out"
! grep -q 'name: owned-by-flux' "$work/rest.yaml" || fail "render: Flux-managed ConfigMap rendered"
! grep -q 'name: owned-by-k3s' "$work/rest.yaml" || fail "render: k3s-deployed ConfigMap rendered"
grep -q 'managed by Flux Kustomization flux-system/apps' "$work/render.log" || { cat "$work/render.log"; fail "render: Flux owner not reported"; }
render --skip-crds --include-gitops --include-distro-managed "$work/restore" 2>/dev/null | grep -q 'name: owned-by-flux' ||
	fail "render --include-gitops: Flux-managed ConfigMap left out"
! grep -q 'ownerReferences' "$work/rest.yaml" || fail "render: ownerReferences left"
! grep -q '^kind: CustomResourceDefinition' "$work/rest.yaml" || fail "--skip-crds wrote CRDs"
[ "$(grep -m1 '^kind: ' "$work/rest.yaml")" = "kind: Namespace" ] || fail "render: Namespaces are not first"
grep -q 's3cret' "$work/rest.yaml" || fail "render: Secret not decrypted"
! grep -Eq '^  (uid|resourceVersion|creationTimestamp):' "$work/rest.yaml" || fail "render: server-set metadata left"
! grep -q '^status:' "$work/rest.yaml" || fail "render: status left"
! grep -q 'name: kube-root-ca.crt' "$work/rest.yaml" || fail "render: kube-root-ca.crt not left out"
kubectl delete configmap app-config -n dumpall-e2e >/dev/null
kubectl delete secret e2e-secret -n dumpall-e2e >/dev/null
kubectl delete deployment app -n dumpall-e2e >/dev/null
kubectl delete widget w -n dumpall-e2e >/dev/null
kubectl apply --server-side --force-conflicts -f "$work/crds.yaml" >/dev/null
kubectl wait --for condition=established crd --all >/dev/null
kubectl apply --server-side --force-conflicts -f "$work/rest.yaml" >"$work/apply.log" 2>&1 || { cat "$work/apply.log"; fail "kubectl apply of the rendered dump failed"; }
SOPS_AGE_KEY_FILE="$work/age.key" "$work/dumpall" diff -s -n dumpall-e2e "$work/restore" >"$work/restore-diff.log" 2>&1 ||
	{ cat "$work/restore-diff.log"; fail "restored namespace differs from the backup"; }

echo "--- render: -n and --namespace-mapping restore a namespace under another name"
render -n dumpall-e2e --namespace-mapping dumpall-e2e:dumpall-e2e-copy --skip-crds "$work/restore" >"$work/copy.yaml" 2>/dev/null
! grep -q 'namespace: dumpall-e2e$' "$work/copy.yaml" || fail "--namespace-mapping: old namespace left"
! grep -q 'namespace: kube-system$' "$work/copy.yaml" || fail "render -n: other namespace rendered"
kubectl apply --server-side -f "$work/copy.yaml" >"$work/copy-apply.log" 2>&1 || { cat "$work/copy-apply.log"; fail "apply of the mapped namespace failed"; }
[ "$(kubectl get configmap app-config -n dumpall-e2e-copy -o jsonpath='{.data}')" = "$(kubectl get configmap app-config -n dumpall-e2e -o jsonpath='{.data}')" ] ||
	fail "--namespace-mapping: ConfigMap not restored into the new namespace"
kubectl get widget w -n dumpall-e2e-copy >/dev/null || fail "--namespace-mapping: custom resource not restored"
! render --namespace-mapping dumpall-e2e:default "$work/restore" >/dev/null 2>&1 || fail "--namespace-mapping onto a namespace of the dump accepted"

echo "--- render: restore into a fresh cluster, like the README says (no --force-conflicts)"
"$bin/etcd" --data-dir "$work/fresh-etcd" \
	--listen-client-urls http://127.0.0.1:23791 --advertise-client-urls http://127.0.0.1:23791 \
	--listen-peer-urls http://127.0.0.1:23801 >"$work/fresh-etcd.log" 2>&1 &
fresh_etcd_pid=$!
"$bin/kube-apiserver" --etcd-servers http://127.0.0.1:23791 \
	--bind-address 127.0.0.1 --secure-port 26444 --cert-dir "$work/fresh-certs" \
	--token-auth-file "$work/tokens.csv" --authorization-mode RBAC \
	--service-account-issuer https://kubernetes.default.svc \
	--service-account-key-file "$work/sa.key" --service-account-signing-key-file "$work/sa.key" \
	--service-cluster-ip-range 10.0.1.0/24 >"$work/fresh-apiserver.log" 2>&1 &
fresh_apiserver_pid=$!
for _ in $(seq 60); do
	kubectl --context fresh get --raw /readyz >/dev/null 2>&1 && break
	sleep 1
done
kubectl --context fresh apply --server-side -f "$work/crds.yaml" >/dev/null
kubectl --context fresh wait --for condition=established crd --all >/dev/null
kubectl --context fresh apply --server-side -f "$work/rest.yaml" >"$work/fresh-apply.log" 2>&1 ||
	{ grep -v '^[a-z].* serverside-applied$' "$work/fresh-apply.log"; fail "restore into a fresh cluster failed"; }
kubectl --context fresh get clusterrole e2e-core-reader >/dev/null || fail "fresh: cluster-scoped resource missing"
# Left out (owned ControllerRevision) and kept without owner (owned ConfigMap) differ on purpose.
SOPS_AGE_KEY_FILE="$work/age.key" "$work/dumpall" --context fresh diff -s -n dumpall-e2e --skip-name-glob 'owned-by-*' "$work/restore" \
	>"$work/fresh-diff.log" 2>&1 || { cat "$work/fresh-diff.log"; fail "fresh cluster differs from the backup"; }

echo "--- restore: into an empty cluster, then again"
"$bin/etcd" --data-dir "$work/target-etcd" \
	--listen-client-urls http://127.0.0.1:23792 --advertise-client-urls http://127.0.0.1:23792 \
	--listen-peer-urls http://127.0.0.1:23802 >"$work/target-etcd.log" 2>&1 &
target_etcd_pid=$!
"$bin/kube-apiserver" --etcd-servers http://127.0.0.1:23792 \
	--bind-address 127.0.0.1 --secure-port 26445 --cert-dir "$work/target-certs" \
	--token-auth-file "$work/tokens.csv" --authorization-mode RBAC \
	--service-account-issuer https://kubernetes.default.svc \
	--service-account-key-file "$work/sa.key" --service-account-signing-key-file "$work/sa.key" \
	--service-cluster-ip-range 10.0.2.0/24 >"$work/target-apiserver.log" 2>&1 &
target_apiserver_pid=$!
for _ in $(seq 60); do
	kubectl --context target get --raw /readyz >/dev/null 2>&1 && break
	sleep 1
done
restore() { SOPS_AGE_KEY_FILE="$work/age.key" "$work/dumpall" --context target restore "$@" "$work/restore"; }
restore --dry-run >"$work/restore-dry.log" 2>&1 || { cat "$work/restore-dry.log"; fail "restore --dry-run failed"; }
grep -q '^Dry-run: [0-9]* create' "$work/restore-dry.log" || { cat "$work/restore-dry.log"; fail "restore --dry-run: no plan"; }
! kubectl --context target get namespace dumpall-e2e >/dev/null 2>&1 || fail "restore --dry-run created a namespace"
# Like the ServiceAccount controller of a real cluster: the namespace and its
# default ServiceAccount exist before the restore.
kubectl --context target create namespace dumpall-e2e >/dev/null
kubectl --context target create serviceaccount default -n dumpall-e2e >/dev/null
restore >"$work/restore.log" 2>&1 || { cat "$work/restore.log"; fail "restore into an empty cluster failed"; }
grep -q 'managed by Flux Kustomization flux-system/apps' "$work/restore.log" || { cat "$work/restore.log"; fail "restore: Flux owner not reported"; }
kubectl --context target get widget -A -o name | grep -q . || fail "restore: custom resource of a restored CRD missing"
kubectl --context target get clusterrole e2e-core-reader >/dev/null || fail "restore: cluster-scoped resource missing"
[ "$(kubectl --context target get serviceaccount -n dumpall-e2e default -o jsonpath='{.imagePullSecrets[*].name}')" = regcred ] ||
	{ cat "$work/restore.log"; fail "restore: imagePullSecrets not added to the default ServiceAccount"; }
! kubectl --context target get configmap -n dumpall-e2e owned-by-flux >/dev/null 2>&1 || fail "restore: Flux-managed ConfigMap restored"
kubectl --context target get configmap -n dumpall-e2e app-config -o jsonpath='{.metadata.managedFields[*].manager}' | grep -q dumpall-restore ||
	fail "restore: field manager is not dumpall-restore"
SOPS_AGE_KEY_FILE="$work/age.key" "$work/dumpall" --context target diff -s -n dumpall-e2e --skip-name-glob 'owned-by-*' "$work/restore" \
	>"$work/target-diff.log" 2>&1 || { cat "$work/target-diff.log"; fail "restored cluster differs from the backup"; }
restore >"$work/restore-again.log" 2>&1 || { cat "$work/restore-again.log"; fail "second restore failed"; }
grep -Eq '^Restore: [0-9]+ unchanged\.$' "$work/restore-again.log" || { cat "$work/restore-again.log"; fail "second restore changed something"; }

echo "--- restore: existing resources that differ"
kubectl --context target patch configmap -n dumpall-e2e app-config --type merge -p '{"data":{"changed":"yes"}}' >/dev/null
kubectl --context target delete configmap -n dumpall-e2e owned-by-controller >/dev/null
! restore --existing fail >"$work/restore-fail.log" 2>&1 || fail "restore --existing=fail ignored a differing resource"
! kubectl --context target get configmap -n dumpall-e2e owned-by-controller >/dev/null 2>&1 || fail "restore --existing=fail wrote something"
restore >"$work/restore-skip.log" 2>&1 || { cat "$work/restore-skip.log"; fail "restore with a differing resource failed"; }
grep -q 'skipped, differs.*app-config: data' "$work/restore-skip.log" || { cat "$work/restore-skip.log"; fail "restore: differing resource not reported"; }
kubectl --context target get configmap -n dumpall-e2e owned-by-controller >/dev/null || fail "restore: missing resource not created"
[ "$(kubectl --context target get configmap -n dumpall-e2e app-config -o jsonpath='{.data.changed}')" = yes ] || fail "restore: changed an existing resource"
! restore --strict >/dev/null 2>&1 || fail "restore --strict ignored a differing resource"
restore --existing update >"$work/restore-update.log" 2>&1 || { cat "$work/restore-update.log"; fail "restore --existing=update failed"; }
grep -q 'update .*app-config: still differs, fields of other field managers: data.changed' "$work/restore-update.log" ||
	{ cat "$work/restore-update.log"; fail "restore --existing=update: field of another manager not reported"; }
# A field another manager changed is a conflict: reported, not forced.
kubectl --context target patch configmap -n dumpall-e2e app-config --type merge -p '{"data":{"greeting":"changed"}}' >/dev/null
! restore --existing update >"$work/restore-conflict.log" 2>&1 || fail "restore --existing=update forced a conflict"
grep -q 'error .*app-config: .*conflict' "$work/restore-conflict.log" || { cat "$work/restore-conflict.log"; fail "restore: conflict not reported"; }
[ "$(kubectl --context target get configmap -n dumpall-e2e app-config -o jsonpath='{.data.greeting}')" = changed ] || fail "restore: conflict was forced"

echo "--- render: a dump without --backup applies to another cluster (raw, it has uid and resourceVersion)"
grep -q "^  uid: " "$work/default/dumpall-e2e/ConfigMap/app-config.yaml" || fail "test setup: the default dump has no uid"
"$work/dumpall" render --skip-crds "$work/default" 2>"$work/raw-render.log" >"$work/raw-render.yaml" ||
	{ cat "$work/raw-render.log"; fail "render of a dump without --backup failed"; }
kubectl --context fresh apply --server-side -f "$work/raw-render.yaml" >"$work/raw-apply.log" 2>&1 ||
	{ grep -v '^[a-z].* serverside-applied$' "$work/raw-apply.log"; fail "render of a dump without --backup did not apply"; }

echo "--- secret: the output applies to another cluster with plain kubectl apply"
kubectl --context fresh create namespace secret-target >/dev/null
sed 's/namespace: dumpall-e2e/namespace: secret-target/' "$work/one-secret.yaml" | kubectl --context fresh apply -f - >/dev/null ||
	fail "secret: kubectl apply of the output failed"
[ "$(kubectl --context fresh get secret -n secret-target e2e-secret -o jsonpath='{.data.password}' | base64 -d)" = s3cret ] ||
	fail "secret: applied value differs"
"$work/dumpall" secret -n dumpall-e2e e2e-secret 2>/dev/null | kubectl --context fresh apply --server-side -f - >/dev/null ||
	fail "secret: kubectl apply of the output into the same namespace of another cluster failed"

echo "ok (kubenorm $kubenorm_version)"
