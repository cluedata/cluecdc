# Sourced by k8s-local.sh. Emit fixed diagnostics rather than raw logs or Event messages.

verify_workloads() {
  k exec deployment/cluecdc-worker -- python -m app.k8s_local verify
  k exec statefulset/kafka -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list >/dev/null
  printf 'Kafka broker accepts requests\n'
}

sanitized_logs() {
  local resources resource lines
  resources=$(k get deployment,statefulset,job -l "$managed" -o name 2>/dev/null) || return
  for resource in $resources; do
    printf '\n%s\n' "$resource"
    lines=$(k logs "$resource" --all-containers --tail=80 2>/dev/null || true)
    case "$lines" in
      *'SECRET_ENCRYPTION_KEY cannot decrypt'*) printf 'Metadata encryption key mismatch. Restore the original key.\n' ;;
      *'InvalidPasswordError'*|*'password authentication failed'*) printf 'PostgreSQL authentication failed. Check the original Secret against the stored role password.\n' ;;
      *'Connection refused'*) printf 'Connection refused. Check Service endpoints and workload readiness.\n' ;;
      *'timed out'*|*'TimeoutError'*) printf 'Connection timed out. Check DNS, endpoints and NetworkPolicies.\n' ;;
      *'Permission denied'*) printf 'A filesystem write was denied. Check the workload UID, writable mounts and PVC permissions.\n' ;;
      *'Local administrator created'*) printf 'Local administrator created and infrastructure registered.\n' ;;
      *'Local administrator already exists'*) printf 'Local administrator already exists and infrastructure is registered.\n' ;;
      *'Metadata is at Alembic head'*) printf 'Authenticated metadata probe passed and Alembic is at head.\n' ;;
      *'Alembic upgrade failed'*) printf 'Alembic upgrade failed. Inspect the migration Job before retrying.\n' ;;
      *'non-active Admin account'*) printf 'The configured administrator email belongs to an inactive or non-Admin user.\n' ;;
      *'required connector plugins'*) printf 'Check plugin discovery in the locally built Connect image.\n' ;;
      '') printf 'Container logs are unavailable. Check pod status and Events.\n' ;;
      *) printf 'No recognized startup error in recent logs. See the owner-scoped kubectl command in the guide for private inspection.\n' ;;
    esac
  done
}

diagnose() {
  local events waiting pending claim secret node image
  printf 'Docker resources and Kind context\n'
  docker info --format 'Docker OS={{.OSType}} architecture={{.Architecture}} memory-bytes={{.MemTotal}} CPUs={{.NCPU}}'
  k config current-context
  k get nodes -o 'custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory,READY:.status.conditions[?(@.type=="Ready")].status'
  k -n kube-system get daemonset calico-node 2>/dev/null || true
  k get namespace "$namespace" --show-labels 2>/dev/null || true
  k get storageclass 2>/dev/null || true
  k get deployments,statefulsets,jobs,pods,pvc,endpointslices -o wide 2>/dev/null || true
  k get service -o 'custom-columns=SERVICE:.metadata.name,SELECTOR:.spec.selector,PORT:.spec.ports[*].port' 2>/dev/null || true
  k get networkpolicy 2>/dev/null || true
  for claim in $(k get pvc -l "$managed" -o jsonpath='{.items[*].spec.volumeName}' 2>/dev/null); do
    k get pv "$claim" --no-headers 2>/dev/null || true
  done
  for secret in cluecdc-secrets cluecdc-local-admin; do
    printf 'Secret keys (%s)\n' "$secret"
    k get secret "$secret" -o go-template='{{range $key, $unused := .data}}{{$key}}{{"\n"}}{{end}}' 2>/dev/null ||
      printf 'Missing or inaccessible. Restore original credentials when storage already exists.\n'
  done
  if [[ -f $state/images ]]; then
    while IFS= read -r image; do
      for node in $nodes; do
        if docker exec "$node" crictl inspecti "docker.io/library/$image" >/dev/null 2>&1; then
          printf 'Image present on %s: %s\n' "$node" "$image"
        else
          printf 'Image missing on %s. Run up to reload %s.\n' "$node" "$image"
        fi
      done
    done <"$state/images"
  fi
  waiting=$(k get pods -o 'jsonpath={range .items[*]}{.status.initContainerStatuses[*].state.waiting.reason}{" "}{.status.containerStatuses[*].state.waiting.reason}{" "}{end}' 2>/dev/null || true)
  events=$(k get events -o 'jsonpath={range .items[*]}{.reason}{": "}{.message}{"\n"}{end}' 2>/dev/null || true)
  pending=$(k get pvc -l "$managed" -o 'jsonpath={.items[?(@.status.phase=="Pending")].metadata.name}' 2>/dev/null || true)
  k get events --sort-by=.metadata.creationTimestamp \
    -o 'custom-columns=REASON:.reason,OBJECT:.involvedObject.name,COUNT:.count' 2>/dev/null || true
  if [[ $events == *'violates PodSecurity'* ]]; then
    printf 'Pod Security admission rejected the consumer pod. Correct its restricted security context before diagnosing a Pending PVC.\n'
  elif [[ -n $pending && $events == *WaitForFirstConsumer* ]]; then
    printf 'A PVC is waiting for a scheduled consumer. Check StatefulSet events and node readiness.\n'
  fi
  if [[ $events == *ProvisioningFailed* || $events == *FailedMount* ]]; then
    printf 'Volume provisioning or mount failed. Check the default StorageClass, provisioner and PVC events.\n'
  fi
  if [[ $events == *FailedCreate* && $events != *'violates PodSecurity'* ]]; then
    printf 'A workload could not create its pod. Check the StatefulSet or Deployment events and namespace admission rules.\n'
  fi
  if [[ $events == *FailedScheduling* ]]; then
    printf 'A pod could not be scheduled. Check node CPU, memory, taints and unbound claims.\n'
  fi
  if [[ $waiting == *ErrImage* || $waiting == *ImagePullBackOff* || $events == *ErrImageNeverPull* ]]; then
    printf 'An image is unavailable in Kind. Run up to rebuild or load the expected image on every node.\n'
  fi
  if [[ $waiting == *CreateContainerConfigError* ]]; then
    printf 'A container references missing configuration. Check the Secret key names and ConfigMap above.\n'
  fi
  if [[ $waiting == *CrashLoopBackOff* ]]; then
    printf 'A container is repeatedly exiting. Check the sanitized workload and migration logs below.\n'
  fi
  if [[ -f $forward_log ]] && grep -qi 'address already in use' "$forward_log"; then
    printf 'The Web port is busy. Run up --port with a free loopback port.\n'
  elif ! forward_running; then
    printf 'Web forwarding is inactive. Run up to verify workloads and restore local access.\n'
  fi
  sanitized_logs || true
}
