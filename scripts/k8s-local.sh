#!/usr/bin/env bash
set +x
set -Eeuo pipefail
umask 077

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
node_image=kindest/node:v1.33.1@sha256:050072256b9a903bd914c0b2866828150cb229cea0efe5892e2b644d5dd3b34f
calico_version=v3.30.3
calico_sha=9382d2b27a76f40c170454b408653e6d71e2205ef0aef069e942bb690e7381d0
managed='cluecdc.io/managed-by=k8s-local'
cluster=cluecdc
namespace=cluecdc
port=
timeout=300
build=auto
confirmed=false
diagnostics=false
work=
locked=false

usage() {
  cat <<'EOF'
Usage: ./scripts/k8s-local.sh COMMAND [OPTIONS]
Commands: up, status, logs, doctor, credentials, restart, upgrade, down, reset, reset-password
Options: --cluster-name NAME, --namespace NAME, --port PORT, --timeout SECONDS
Startup: --build to rebuild images, --no-build to require cached images
Reset: --yes to confirm deletion of the local deployment's data and credentials
EOF
}

die() { printf 'ClueCDC: %s\n' "$*" >&2; exit 1; }
k() { kubectl --kubeconfig "$kubeconfig" --context "kind-$cluster" --namespace "$namespace" "$@"; }

command=${1:-help}
[[ $# == 0 ]] || shift
case "$command" in
  help|-h|--help) usage; exit 0 ;;
  up|status|logs|doctor|credentials|restart|upgrade|down|reset|reset-password) ;;
  *) usage >&2; die "Unknown command $command." ;;
esac
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cluster-name|--namespace|--port|--timeout)
      [[ $# -ge 2 && $2 != --* ]] || die "$1 requires a value."
      case "$1" in
        --cluster-name) cluster=$2 ;;
        --namespace) namespace=$2 ;;
        --port) port=$2 ;;
        --timeout) timeout=$2 ;;
      esac
      shift 2 ;;
    --build|--no-build)
      [[ $command == up || $command == upgrade ]] || die "$1 is for up and upgrade."
      [[ $build == auto ]] || die "Choose either --build or --no-build."
      build=${1#--}; shift ;;
    --yes) [[ $command == reset ]] || die "--yes is for reset."; confirmed=true; shift ;;
    *) die "Unknown option $1." ;;
  esac
done
for name in "$cluster" "$namespace"; do
  [[ $name =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ && ${#name} -le 63 ]] ||
    die "Cluster and namespace names must be lowercase DNS labels."
done
case "$namespace" in default|kube-*) die "Choose an application namespace." ;; esac
[[ -z $port || ( $port =~ ^[1-9][0-9]{0,4}$ && $port -le 65535 ) ]] || die "Invalid Web port."
[[ $timeout =~ ^[1-9][0-9]{0,4}$ ]] || die "Timeout must be a positive number of seconds."
if [[ $command == reset && $confirmed != true ]]; then
  die "Reset deletes this deployment's metadata, Kafka storage and Secrets. Run reset --yes to confirm."
fi
for tool in docker kind kubectl curl git; do
  command -v "$tool" >/dev/null || die "Install $tool and add it to PATH."
done
[[ $(docker info --format '{{.OSType}}' 2>/dev/null) == linux ]] ||
  die "Start Docker and enable Linux containers in this shell (including WSL integration)."
export KIND_EXPERIMENTAL_PROVIDER=docker

state="${CLUECDC_K8S_STATE_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/cluecdc/kind}/$cluster/$namespace"
mkdir -p -- "$state"
state=$(cd -- "$state" && pwd -P)
chmod 700 "$state"
kubeconfig="$state/kubeconfig"
forward_log="$state/forward.log"
source "$root/scripts/k8s-local-diagnostics.sh"

finish() {
  local code=$?
  trap - EXIT
  if [[ $code != 0 && $diagnostics == true ]]; then
    printf 'Deployment failed. Collecting sanitized diagnostics for %s/%s.\n' "$cluster" "$namespace" >&2
    diagnose >&2 || true
  fi
  if [[ -n $work ]]; then
    # The directory is created below by mktemp inside this deployment's private state.
    rm -rf -- "$work"
  fi
  [[ $locked == false ]] || rmdir -- "$state/run.lock"
  exit "$code"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

case "$command" in
  up|upgrade|restart|down|reset)
    mkdir -- "$state/run.lock" 2>/dev/null ||
      die "Another lifecycle command holds $state/run.lock. Remove that empty directory only after confirming the other command has stopped."
    locked=true ;;
esac

cluster_created=false
clusters=$(kind get clusters)
if ! grep -Fxq "$cluster" <<<"$clusters"; then
  [[ $command == up ]] || die "Kind cluster $cluster is missing. Run up to create it."
  printf 'Creating Kind cluster %s\n' "$cluster"
  kind create cluster --name "$cluster" --config "$root/deploy/kubernetes/tests/kind.yaml" \
    --image "$node_image" --kubeconfig "$kubeconfig" --wait 0s
  cluster_created=true
fi
config_snapshot=$(mktemp "$state/kubeconfig.XXXXXXXX")
kind get kubeconfig --name "$cluster" >"$config_snapshot"
mv -- "$config_snapshot" "$kubeconfig"
nodes=$(kind get nodes --name "$cluster")
[[ -n $nodes ]] || die "No Docker nodes found for Kind cluster $cluster."
for node in $nodes; do
  [[ $(docker inspect --format '{{ index .Config.Labels "io.x-k8s.kind.cluster" }}' "$node") == "$cluster" ]] ||
    die "Kind node identity could not be verified."
done
[[ $(k config current-context) == "kind-$cluster" ]] || die "Unexpected Kubernetes context."
server_nodes=$(k get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
[[ $(sort <<<"$server_nodes") == "$(sort <<<"$nodes")" ]] ||
  die "Kubernetes API nodes do not match the selected Kind cluster."
if [[ $cluster_created == true ]]; then
  k -n kube-system create configmap cluecdc-local-kind --from-literal=cni=calico
fi

check_cni() {
  if ! k -n kube-system get daemonset calico-node >/dev/null 2>&1; then
    [[ $(k -n kube-system get configmap cluecdc-local-kind --ignore-not-found -o name) ]] ||
      die "The existing Kind cluster has no Calico daemonset. Select a fresh --cluster-name for a policy-enforcing cluster."
    curl -fsSL --retry 2 --max-time 120 \
      "https://raw.githubusercontent.com/projectcalico/calico/$calico_version/manifests/calico.yaml" \
      -o "$work/calico.yaml"
    local digest
    if command -v sha256sum >/dev/null; then
      digest=$(sha256sum "$work/calico.yaml")
    else
      digest=$(shasum -a 256 "$work/calico.yaml")
    fi
    [[ ${digest%% *} == "$calico_sha" ]] || die "Calico manifest checksum did not match."
    k -n kube-system apply -f "$work/calico.yaml"
  fi
  k -n kube-system rollout status daemonset/calico-node --timeout="${timeout}s"
  k wait --for=condition=Ready nodes --all --timeout="${timeout}s"
  k -n kube-system rollout status deployment/coredns --timeout="${timeout}s"
}

existing_namespace=$(k get namespace "$namespace" --ignore-not-found -o name)
if [[ -n $existing_namespace ]]; then
  owner=$(k get namespace "$namespace" -o 'go-template={{index .metadata.labels "cluecdc.io/managed-by"}}')
  [[ $owner == k8s-local ]] ||
    die "Namespace $namespace already exists outside this deployment. Choose another --namespace."
  if [[ $command == up || $command == upgrade || $command == restart ]]; then
    diagnostics=true
  fi
elif [[ $command != up && $command != upgrade && $command != doctor ]]; then
  die "Namespace $namespace is missing. Run up first."
fi
origin=$(k get configmap cluecdc-config --ignore-not-found -o jsonpath='{.data.PUBLIC_URL}' 2>/dev/null || true)
configured_port=${origin#http://localhost:}
if [[ -z $port ]]; then
  port=${configured_port:-3000}
  [[ $port =~ ^[1-9][0-9]{0,4}$ && $port -le 65535 ]] || port=3000
elif [[ $command == restart && -n $configured_port && $port != "$configured_port" ]]; then
  die "Use up --port $port to change the Web port and its allowed origin together."
fi
url="http://localhost:$port"

image_for() {
  local component=$1 dockerfile=$2 source_hash cache id image
  shift 2
  source_hash=$(
    cd "$root"
    git -c safe.directory="$root" ls-files -z --cached --others --exclude-standard -- .dockerignore "$dockerfile" "$@" |
      while IFS= read -r -d '' file; do
        [[ -f $file ]] || continue
        printf '%s\0' "$file"
        git hash-object --no-filters -- "$file"
      done | git hash-object --stdin
  )
  cache="cluecdc-local-$component:src-$source_hash"
  if [[ $build == build ]] || ! docker image inspect "$cache" >/dev/null 2>&1; then
    [[ $build != no-build ]] || die "Missing cached $component image for this source. Run up without --no-build."
    docker build -f "$root/$dockerfile" -t "$cache" "$root" >&2 || die "Failed to build $component."
  fi
  id=$(docker image inspect --format '{{.Id}}' "$cache") || die "Could not inspect $component image."
  image="cluecdc-local-$component:img-${id#sha256:}"
  docker tag "$id" "$image" || die "Could not tag $component image."
  printf '%s\n' "$image"
}

load_image() {
  local image=$1 node missing=false
  for node in $nodes; do
    if ! docker exec "$node" crictl inspecti "docker.io/library/$image" >/dev/null 2>&1; then
      missing=true
    fi
  done
  if [[ $missing == true ]]; then
    kind load docker-image "$image" --name "$cluster"
  fi
  for node in $nodes; do
    docker exec "$node" crictl inspecti "docker.io/library/$image" >/dev/null ||
      die "Image $image is missing inside node $node."
  done
}

render() {
  local revision postgres_size=${CLUECDC_METADATA_STORAGE:-2Gi} kafka_size=${CLUECDC_KAFKA_STORAGE:-4Gi}
  [[ $postgres_size =~ ^[1-9][0-9]*Gi$ && $kafka_size =~ ^[1-9][0-9]*Gi$ ]] ||
    die "Storage overrides must be positive whole Gi values."
  revision=$(cd "$root"; { printf '%s\n' "$api_image"; git hash-object deploy/kubernetes/overlays/local/{jobs,job-settings}.yaml; } | git hash-object --stdin)
  migration_job="cluecdc-migrate-${revision:0:14}"
  admin_job="cluecdc-admin-${revision:0:14}"
  cp -R -- "$root/deploy/kubernetes" "$work/kubernetes"
  mkdir -- "$work/render"
  cat >"$work/render/kustomization.yaml" <<EOF
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: $namespace
resources: [../kubernetes/overlays/local]
images:
  - { name: cluecdc-local-api, newTag: ${api_image#*:} }
  - { name: cluecdc-local-web, newTag: ${web_image#*:} }
  - { name: cluecdc-local-connect, newTag: ${connect_image#*:} }
patches:
  - target: { kind: ConfigMap, name: cluecdc-config }
    patch: |-
      - { op: replace, path: /data/PUBLIC_URL, value: "$url" }
      - op: replace
        path: /data/CORS_ORIGINS
        value: '["$url"]'
  - target: { kind: Deployment, name: cluecdc-api|cluecdc-worker }
    patch: |-
      - { op: add, path: /spec/template/metadata/annotations, value: { cluecdc.io/public-url: "$url" } }
  - target: { kind: Job, name: cluecdc-migrate }
    patch: |-
      - { op: replace, path: /metadata/name, value: "$migration_job" }
  - target: { kind: Job, name: cluecdc-admin }
    patch: |-
      - { op: replace, path: /metadata/name, value: "$admin_job" }
  - target: { kind: StatefulSet, name: cluecdc-metadata }
    patch: |-
      - { op: replace, path: /spec/volumeClaimTemplates/0/spec/resources/requests/storage, value: "$postgres_size" }
  - target: { kind: StatefulSet, name: kafka }
    patch: |-
      - { op: replace, path: /spec/volumeClaimTemplates/0/spec/resources/requests/storage, value: "$kafka_size" }
EOF
  kubectl kustomize "$work/render" >"$work/manifests.yaml"
}

secret_helper() {
  docker run --rm -i --network none --read-only --cap-drop ALL --security-opt no-new-privileges \
    -e METADATA_PASSWORD -e DATABASE_URL -e SECRET_ENCRYPTION_KEY -e CONNECT_SECRET_TOKEN \
    -e SESSION_SECRET -e DEFAULT_ADMIN_EMAIL -e DEFAULT_ADMIN_PASSWORD -e CLUECDC_FIXED_ADMIN_PASSWORD \
    --entrypoint python "$api_image" -c "$(cat "$root/scripts/k8s_local_secrets.py")" "$1" "$namespace" "$2"
}

ensure_secret() {
  local name=$1 existing pvc
  existing=$(k get secret "$name" --ignore-not-found -o json)
  if [[ -n $existing ]]; then
    printf '%s' "$existing" | secret_helper validate "$name"
  else
    pvc=$(k get pvc data-cluecdc-metadata-0 data-kafka-0 --ignore-not-found -o name)
    [[ -z $pvc ]] || die "Secret $name is missing with existing storage. Restore the original Secret before starting."
    secret_helper create "$name" </dev/null | k create -f -
  fi
}

wait_apps() {
  local app
  for app in cluecdc-api cluecdc-worker cluecdc-web kafka-connect; do
    k rollout status deployment/"$app" --timeout="${timeout}s"
  done
}

run_job() {
  local name=$1 phase=$2 end conditions
  conditions=$(k get job "$name" --ignore-not-found \
    -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}')
  if [[ $conditions == *Failed* ]]; then
    [[ $(k get job "$name" -o 'go-template={{index .metadata.labels "cluecdc.io/managed-by"}}') == k8s-local ]] ||
      die "Job $name is outside this deployment."
    k delete job "$name" --timeout="${timeout}s"
  fi
  k apply -f "$work/manifests.yaml" -l "cluecdc.io/phase=$phase"
  end=$((SECONDS + timeout))
  while (( SECONDS < end )); do
    conditions=$(k get job "$name" \
      -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}')
    [[ $conditions != *Failed* ]] || die "Job $name failed. Run logs for sanitized details."
    [[ $conditions != *Complete* ]] || { printf 'Job %s completed\n' "$name"; return; }
    sleep 2
  done
  die "Job $name did not complete within ${timeout}s. Run doctor to inspect startup."
}

forward_running() {
  [[ -f $state/forward.pid ]] || return 1
  read -r forward_pid forward_port <"$state/forward.pid"
  [[ $forward_pid =~ ^[0-9]+$ ]] &&
    [[ $(ps -ww -p "$forward_pid" -o command= 2>/dev/null) == *"cluecdc-forward"*" $kubeconfig "* ]]
}

stop_forward() {
  if forward_running; then
    kill "$forward_pid" 2>/dev/null || true
  fi
  rm -f -- "$state/forward.pid"
}

check_port() {
  if forward_running && [[ $forward_port == "$port" ]]; then return; fi
  if (exec 9<>/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    die "Loopback port $port is occupied. Choose another --port."
  fi
}

start_forward() {
  if ! forward_running || [[ $forward_port != "$port" ]]; then
    check_port
    stop_forward
    : >"$forward_log"
    nohup bash -c '
      trap '"'"'kill "$child" 2>/dev/null || true; exit 0'"'"' TERM INT
      while true; do
        "$1" --kubeconfig "$2" --context "$3" --namespace "$4" \
          port-forward --address 127.0.0.1 service/cluecdc-web "$5:3000" &
        child=$!
        wait "$child"
        sleep 2
      done
    ' cluecdc-forward "$(command -v kubectl)" "$kubeconfig" "kind-$cluster" "$namespace" "$port" \
      </dev/null >"$forward_log" 2>&1 &
    printf '%s %s\n' "$!" "$port" >"$state/forward.pid"
  fi
  local end=$((SECONDS + timeout))
  while (( SECONDS < end )); do
    if grep -Fq "Forwarding from 127.0.0.1:$port" "$forward_log" &&
      curl --noproxy '*' -fsS --max-time 3 "$url/login" -o /dev/null; then
      return
    fi
    if grep -qi 'address already in use' "$forward_log"; then
      stop_forward
      die "Loopback port $port could not be bound. Choose another --port."
    fi
    sleep 1
  done
  die "Web forwarding did not become ready at $url. Run doctor."
}

case "$command" in
  up|upgrade)
    check_port
    work=$(mktemp -d "$state/work.XXXXXXXX")
    diagnostics=true
    check_cni
    api_image=$(image_for api infrastructure/docker/api.Dockerfile apps/api)
    web_image=$(image_for web Dockerfile package.json package-lock.json apps/web packages)
    connect_image=$(image_for connect infrastructure/docker/connect.Dockerfile infrastructure/connect)
    for image in "$api_image" "$web_image" "$connect_image"; do load_image "$image"; done
    printf '%s\n' "$api_image" "$web_image" "$connect_image" >"$state/images"
    render
    k apply -f "$work/manifests.yaml" -l "$managed" --dry-run=client -o name >/dev/null
    k apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: $namespace
  labels:
    cluecdc.io/managed-by: k8s-local
    pod-security.kubernetes.io/enforce: restricted
    pod-security.kubernetes.io/audit: restricted
    pod-security.kubernetes.io/warn: restricted
EOF
    ensure_secret cluecdc-secrets
    ensure_secret cluecdc-local-admin
    k apply -f "$work/manifests.yaml" -l 'cluecdc.io/phase notin (namespace,migration,bootstrap,applications)'
    k rollout status statefulset/cluecdc-metadata --timeout="${timeout}s"
    k rollout status statefulset/kafka --timeout="${timeout}s"
    run_job "$migration_job" migration
    run_job "$admin_job" bootstrap
    k apply -f "$work/manifests.yaml" -l cluecdc.io/phase=applications
    wait_apps
    verify_workloads
    start_forward
    k get deployment,statefulset,pvc -l "$managed"
    email=$(k get secret cluecdc-local-admin -o go-template='{{.data.email | base64decode}}')
    printf '\nClueCDC deployment successful.\nURL: %s\nAdministrator: %s\n' "$url" "$email"
    printf 'Retrieve initial credentials with ./scripts/k8s-local.sh credentials --cluster-name %s --namespace %s\n' "$cluster" "$namespace"
    ;;
  status)
    k get pod,service,deployment,statefulset,job,pvc -l "$managed" -o wide
    if forward_running; then printf 'Web forwarding at http://localhost:%s\n' "$forward_port"; fi
    ;;
  logs) sanitized_logs ;;
  doctor)
    diagnose
    verify_workloads
    curl --noproxy '*' -fsS --max-time 5 "$url/login" -o /dev/null ||
      die "Web is unavailable at $url. Run up to restore forwarding or select a free port."
    printf 'Local Web access is healthy at %s\n' "$url"
    ;;
  credentials)
    k get secret cluecdc-local-admin -o go-template='{{"Initial administrator: "}}{{.data.email | base64decode}}{{"\nInitial password: "}}{{.data.password | base64decode}}{{"\n"}}'
    ;;
  reset-password)
    email=$(k get secret cluecdc-local-admin -o go-template='{{.data.email | base64decode}}')
    k exec -it deployment/cluecdc-api -- python -m app.cli reset-admin-password --email "$email"
    ;;
  restart)
    stop_forward
    for sts in cluecdc-metadata kafka; do
      k rollout restart statefulset/"$sts"
      k rollout status statefulset/"$sts" --timeout="${timeout}s"
    done
    k rollout restart deployment -l "$managed"
    wait_apps
    verify_workloads
    start_forward
    ;;
  down)
    stop_forward
    k scale deployment,statefulset -l "$managed" --replicas=0
    pods="$managed,app.kubernetes.io/name in (cluecdc-api,cluecdc-worker,cluecdc-web,cluecdc-metadata,kafka,kafka-connect)"
    if [[ -n $(k get pods -l "$pods" -o name) ]]; then
      k wait --for=delete pod -l "$pods" --timeout="${timeout}s"
    fi
    ;;
  reset)
    stop_forward
    k delete deployment,statefulset,job,service,configmap,networkpolicy -l "$managed" \
      --timeout="${timeout}s"
    k delete pvc,secret -l "$managed" --timeout="${timeout}s"
    printf 'Local data and credentials reset in %s/%s.\n' "$cluster" "$namespace"
    ;;
esac
