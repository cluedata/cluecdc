# Kubernetes deployment

## Local Kind Quick Start

Install Git, Bash, curl, Docker with Linux containers, Kind and a matching
kubectl. The reference setup uses Kind v0.29.0, Kubernetes v1.33.1 and Calico
v3.30.3. The first run needs access to public registries and build dependencies.

```bash
git clone https://github.com/cluedata/cluecdc.git
cd cluecdc
./scripts/k8s-local.sh up
./scripts/k8s-local.sh credentials
```

Open <http://localhost:3000> and sign in as `admin@cluecdc.local` with the
generated password. Kafka and Connect are registered for you. Add a source
and destination connection to create a pipeline.

On Windows, run the commands inside WSL2 with Docker Desktop integration
enabled for the distro. Cloning onto the Linux filesystem can speed up builds.
Keep WSL running while accessing the URL from Windows. If you use custom WSL
networking, check localhost forwarding from both Windows and the distro.
On macOS, use Docker Desktop with Linux containers. On Linux, use Docker Engine
or Docker Desktop. See [Kind on WSL2](https://kind.sigs.k8s.io/docs/user/using-wsl2/)
and the [Kind Quick Start](https://kind.sigs.k8s.io/docs/user/quick-start/).

The Web forward binds to `127.0.0.1`. PostgreSQL, Kafka and Connect use
cluster-only Services. Choose `--cluster-name`, `--namespace`, `--port`
and `--timeout` to select a target, Web port and per-phase timeout in seconds.
The script installs Calico on new clusters and reuses existing Kind clusters
with Calico. Choose a different cluster or namespace when those names already
belong to another deployment.

```bash
./scripts/k8s-local.sh up --cluster-name cluecdc-dev --namespace cdc-dev --port 3100
./scripts/k8s-local.sh doctor --cluster-name cluecdc-dev --namespace cdc-dev
```

`up` and `upgrade` reuse images for the same source. Use `--build` to
rebuild or `--no-build` to require cached images. Set
`CLUECDC_METADATA_STORAGE` or `CLUECDC_KAFKA_STORAGE` before first deployment
to override the 2Gi and 4Gi claim requests. Storage changes on a populated
cluster depend on the provisioner. The default running workloads request about
1.1 CPU cores and 2.2 GiB of memory before Kubernetes, Calico and image builds.
The Windows/WSL2 verification used Docker with about 15 GiB available. A smaller
minimum has not been measured. The single-replica stack is for development.

### Credentials and lifecycle

First startup generates technical credentials and a random Admin password.
To supply your own, export the initial values before `up`.
`CLUECDC_FIXED_ADMIN_PASSWORD=1` opts into the local `cluecdc-admin` password.
Later runs validate the original Secrets and reject conflicting overrides.
See the [configuration reference](../../docs/operations/configuration.md#local-kind-overrides).

| Command | Behavior |
| --- | --- |
| `up` | Reconcile the deployment, verify readiness and start Web forwarding |
| `status` | Show workloads, Jobs, Services, claims and forwarding |
| `doctor` | Inspect admission, storage, images, DNS, database authentication, Kafka and Connect |
| `logs` | Show sanitized findings from workload and initialization logs |
| `restart` | Roll the managed workloads and verify recovery |
| `upgrade` | Apply current source and manifests and run the image's migration Job |
| `down` | Stop workloads and forwarding while preserving claims and Secrets |
| `reset --yes` | Delete managed data and credentials in the chosen namespace |
| `reset-password` | Prompt for a new Admin password, update its hash and revoke existing sessions |

Use `credentials` in a private terminal. After a password reset it still
shows the initial bootstrap password. Back up the generated Secrets, metadata
and Kafka state before a destructive reset or a cluster move.

If startup fails, `doctor` distinguishes admission and scheduling failures
from storage problems and shows which Pods or Services are failing.
For private Job inspection, use `kubectl --kubeconfig PATH -n NAMESPACE logs job/NAME`.
The kubeconfig lives at
`${XDG_STATE_HOME:-$HOME/.local/state}/cluecdc/kind/CLUSTER/NAMESPACE/kubeconfig`.
Treat it as a private cluster administrator credential.
Kafka and Connect's upstream entrypoints write runtime configuration to their
container filesystems. Both containers run as non-root without added capabilities.

## Production

This Kustomize base deploys only the ClueCDC web, API, and worker tiers. It
requires independently operated PostgreSQL, Kafka, and Kafka Connect services;
`metadata.yaml` and `connect.yaml` are retained as development references but
are deliberately absent from `kustomization.yaml`.
`kubectl apply -k deploy/kubernetes` and
`kubectl apply -k deploy/kubernetes/overlays/production` render the same resources.

Required Secret name: `cluecdc-secrets`. Required keys:

- `database-url`: authenticated external PostgreSQL SQLAlchemy URL
- `secret-encryption-key`: Fernet key preserved with metadata backups
- `connect-secret-token`: shared only with approved Kafka Connect workers
- `session-secret`: unique random value of at least 32 characters

Provision the Secret outside this repository with the cluster's approved
external-secret workflow. The rendered manifests contain neither a Secret nor
plaintext credentials, and service-account token automounting is disabled.

The base is production-only: session authentication, an HTTPS public origin,
two API replicas, two workers, two web replicas, restricted pod security,
read-only root filesystems, bounded scratch volumes, resource bounds, startup /
readiness / liveness probes, and a 30-second termination grace period. Replace
the example hostname and pin images to an immutable registry tag or digest in
an environment overlay.

Only the web Service is reachable through the TLS Ingress. API and web Services
remain ClusterIP. NetworkPolicy denies ingress by default, admits ingress-nginx
to web, and admits web, explicitly labelled Connect clients, and monitoring to
API. Adapt selectors to the installed ingress controller. Label an in-cluster
Connect pod `cluecdc.io/connect-client=true`; for a separate namespace, label
both its namespace and pod. An out-of-cluster Connect service needs an
equivalent private route to `/internal/secrets` and a narrowly scoped IP policy.

Run `python scripts/deployment_validation.py` after every overlay change. See
`docs/deployment/kubernetes.md` for dependency and rollout procedures.
