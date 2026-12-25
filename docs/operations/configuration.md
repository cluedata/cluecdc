# Configuration reference

The local Compose stack starts with `docker compose up -d --build --wait`.
Use the root `.env.example` as a reference for optional overrides. Shell values
take precedence over `.env`. The API validates required and security-sensitive
settings at startup.

<a id="optional-unique-local-secrets"></a>

## Local credentials

On a fresh installation, the one-shot `secrets-init` service uses secure randomness
to generate missing metadata, encryption, session, and Kafka Connect credentials.
Docker stores generated values in the project’s `compose-secrets` named volume.
The consumers read the volume at runtime and reuse their credentials across
restarts, rebuilds, and `docker compose down` followed by `up`.
The public development Admin remains `admin@cluecdc.local` / `cluecdc-admin`.

To provide your own credentials, set `SECRET_ENCRYPTION_KEY` to a Fernet key,
`SESSION_SECRET` to a random signing secret, and `CONNECT_SECRET_TOKEN` to a
random token of at least 32 characters. `METADATA_PASSWORD` sets the PostgreSQL
role password. `CLUECDC_LOCAL_PASSWORD` is the shared override for metadata and
demo fixtures. Per-service settings take precedence over this shared override.
For demos, these are `POSTGRES_DEMO_ADMIN_PASSWORD`, `POSTGRES_DEMO_SOURCE_PASSWORD`,
`POSTGRES_DEMO_DESTINATION_PASSWORD`, the matching `MYSQL_DEMO_*` variables,
`MINIO_SECRET_KEY`, and `CLICKHOUSE_TEST_PASSWORD`. Compose keeps explicitly
configured credentials in their original configuration source. Protect that
source and the secrets volume. A conflicting override for a generated value
stops startup and names the setting to recover.

## Existing installations

1. Follow the [backup procedure](backup-restore.md) for metadata, the secrets
   volume if present, and any explicitly configured values. Record the project name.
2. Keep the existing `.env`, shell settings, or `--env-file` used to supply the
   original credentials. For older demo installations, supply the original
   per-role credentials if they were implicit in the previous deployment.
3. Start with the same project name (default `cluecdc`) and existing volumes.
   Check readiness, login, saved connections, and connector state.

If `secrets-init` reports a missing credential with existing data, restore the
matching secrets volume or supply the original value from backup. If metadata
rejects the password or the API reports that the encryption key cannot decrypt
the data, recover the original configuration before retrying. Keep the current
database passwords, encryption key, session secret, and token through the upgrade.

## Production

`ENVIRONMENT=production` in Compose requires explicit metadata, encryption,
session, and service credentials. Provision them through your secret manager,
set `BOOTSTRAP_DEFAULT_ADMIN=false`, and configure HTTPS and session authentication.
Use the [production deployment guide](../deployment/production.md) for production
topology and security. Kubernetes and other standalone deployments supply the
existing application settings through their deployment environment.

## Local Kind overrides

Local Kind reads optional overrides from the invoking environment.
`METADATA_PASSWORD`, `DATABASE_URL`, `SECRET_ENCRYPTION_KEY`, `SESSION_SECRET`,
and `CONNECT_SECRET_TOKEN` set initial technical credentials. A custom
`DATABASE_URL` must identify the bundled `cluecdc` database and role.
If you set both the URL and `METADATA_PASSWORD`, use the same password in both.
`DEFAULT_ADMIN_EMAIL` and `DEFAULT_ADMIN_PASSWORD` configure the initial local
Admin. Subsequent runs verify overrides against the saved Secrets.
See [local Kind](../deployment/kubernetes.md#local-kind-quick-start).

Kind sets `ENFORCE_SESSION_ORIGIN=true` for cookie-authenticated writes. Use
`up --port` to change the forwarded port, public URL and origin allowlist.

## Environment variables

| Variable                      | Required       | Purpose                                                |
| ----------------------------- | -------------- | ------------------------------------------------------ |
| `ENVIRONMENT`                 | No             | `development`, `test`, or `production`                 |
| `DATABASE_URL`                | API            | Async SQLAlchemy metadata URL; production requires authenticated PostgreSQL |
| `SECRET_ENCRYPTION_KEY`       | Yes            | URL-safe 32-byte Fernet key                            |
| `CONNECT_SECRET_TOKEN`        | Yes            | 32+ character machine credential for secret resolution |
| `AUTH_MODE`                   | No             | `session`; `developer`/`token` remain for compatibility |
| `BOOTSTRAP_DEFAULT_ADMIN`     | No             | Create the public Admin in development only             |
| `DEFAULT_ADMIN_EMAIL`         | Development    | Initial public Admin email                               |
| `DEFAULT_ADMIN_PASSWORD`      | Development    | Initial public Admin password (minimum 8 characters)     |
| `SESSION_SECRET`              | Production     | Unique 32+ character key for session token digests     |
| `SESSION_TTL_SECONDS`         | No             | Browser session lifetime (default 28800)                |
| `INVITE_TTL_SECONDS`          | No             | Invite lifetime (default 86400)                         |
| `PUBLIC_URL`                  | Yes            | External web origin used in generated invite links     |
| `AUTH_TOKENS_JSON`            | Legacy token mode | SHA-256 token hash to actor/role JSON mapping        |
| `CORS_ORIGINS`                | Production     | JSON array of explicit HTTPS origins including `PUBLIC_URL` |
| `LOG_LEVEL`                   | No             | `debug`, `info`, `warn`/`warning`, or `error`          |
| `WORKER_CONCURRENCY`          | No             | Bounded worker concurrency, 1–32 (default 4)            |
| `JOB_LEASE_SECONDS`           | No             | Renewable job lease, 30–3600 seconds (default 300)      |
| `JOB_MAX_ATTEMPTS`            | No             | Maximum failed/expired job attempts (default 3)        |
| `JOB_RETRY_BASE_SECONDS`      | No             | Initial automatic retry delay (default 2 seconds)      |
| `JOB_RETRY_MAX_SECONDS`       | No             | Maximum exponential retry delay (default 60 seconds)   |
| `JOB_RETRY_JITTER_RATIO`      | No             | Positive retry jitter ratio, 0–1 (default 0.2)         |
| `CONNECTOR_OPERATION_LEASE_SECONDS` | No        | Expiry for a crashed lifecycle operation (default 300) |
| `AUTO_RECOVERY_ENABLED`       | No             | Restart transiently failed sink tasks automatically (default true) |
| `AUTO_RECOVERY_MAX_ATTEMPTS`  | No             | Consecutive task restart limit per outage (default 5)  |
| `AUTO_RECOVERY_BASE_DELAY_SECONDS` | No        | Initial sink-task recovery cooldown (default 10 seconds) |
| `AUTO_RECOVERY_MAX_DELAY_SECONDS` | No         | Maximum exponential recovery cooldown (default 300 seconds) |
| `AUTO_RECOVERY_JITTER_RATIO`  | No             | Positive recovery-delay jitter ratio, 0–1 (default 0.2) |
| `RECONCILE_INTERVAL_SECONDS`  | No             | Runtime observation interval                           |
| `INFRASTRUCTURE_HEALTH_INTERVAL_SECONDS` | No | Kafka and Kafka Connect health interval (default 30s) |
| `INTEGRATION_TIMEOUT_SECONDS` | No             | External request timeout                               |
| `ALLOW_INSECURE_KAFKA`        | No             | Permit non-TLS Kafka in production after explicit review |
| `OBSERVABILITY_ENABLED`      | No             | Enable cached read-only collection (default true) |
| `OBSERVABILITY_INTERVAL_SECONDS` | No          | Collection interval, 30–300 seconds (default 60) |
| `OBSERVABILITY_EXPORTERS`    | No             | Explicit trusted worker-to-exporter mappings; see monitoring |
| `OBSERVABILITY_EXPORTER_TOKEN` | No           | Optional independent exporter bearer credential |
| `AZURE_MANAGED_IDENTITY_ENABLED` | No          | Enable Azure identity capability only on configured Azure hosts |
| `API_INTERNAL_URL`            | Web production | Private origin of the ClueCDC API                      |

Core/demo ports use `CLUECDC_WEB_PORT`, `CLUECDC_API_PORT`, `KAFKA_PORT`,
`KAFKA_CONNECT_PORT`, `METADATA_PORT` (demo only), `POSTGRES_DEMO_PORT`,
`MYSQL_DEMO_PORT`, and `MINIO_PORT`. They configure development infrastructure, not the ClueCDC domain
model. Kafka and Kafka Connect endpoints are registered resources because one
installation can manage user-selected infrastructure.

For all advanced defaults and bounds consult `apps/api/app/core/config.py`.
The [monitoring guide](monitoring.md) describes exporter trust. Settings absent
from Compose's environment mapping can be supplied using an explicit deployment
override or Kubernetes environment configuration.

`CLICKHOUSE_TEST_PORT` and `CLICKHOUSE_TEST_PASSWORD` overrides in `.env`
belong only to the optional ClickHouse integration fixture. BigQuery service
account JSON, Redshift/AWS credentials, and Synapse SQL/storage credentials are
Connection secrets entered through ClueCDC and encrypted in metadata; they are
not application environment variables. ADC, AWS default credentials, and Azure
managed identity are available only when the deployment platform supplies them.

Never put raw bearer tokens in `AUTH_TOKENS_JSON`; store SHA-256 hashes. Never
commit `.env`. Back up `SESSION_SECRET` and `SECRET_ENCRYPTION_KEY` with
metadata: changing the session secret signs out every user, while losing the
encryption key makes stored connection secrets unrecoverable.

Production validation runs while the API, worker, CLI, or migration process
loads configuration. It rejects wildcard or non-HTTPS CORS entries, URLs with
credentials or paths, missing metadata credentials, known development values,
low-diversity secrets, and reuse of one value for multiple security secrets.
Validation messages identify the setting but never include its value.
