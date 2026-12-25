# Installation

## Clone and start

Check the [platform prerequisites](prerequisites.md) first. Use Linux containers
on Docker Desktop for macOS/Windows or Docker Engine on Ubuntu/Linux.

```bash
git clone https://github.com/cluedata/cluecdc.git
cd cluecdc
docker compose up -d --build --wait
```

Docker runs the initializer on first startup. The project’s `compose-secrets`
volume stores the generated metadata password, encryption key, session signing
secret, and Kafka Connect service token. `.env` is optional. Keep any explicit
overrides and the secrets volume private and backed up.
Existing installations must retain their credentials and volumes; read the
[upgrade instructions](../operations/configuration.md#existing-installations).

Open the UI at <http://localhost:3000/login> and sign in with
`admin@cluecdc.local` / `cluecdc-admin`. This account is only for the
loopback development stack. The API documentation is at
<http://localhost:8000/docs>.

## Confirm readiness

```bash
docker compose ps
curl http://localhost:8000/health/ready
curl http://localhost:3000
```

The long-running services should be up. `secrets-init` exits successfully after
initialization. Inspect `docker compose logs --tail 100 SERVICE` if startup fails.

## Demo and tests

```bash
docker compose -f docker-compose.yml -f docker-compose.demo.yml up -d --build --wait
```

The demo extension adds PostgreSQL/MySQL source and destination fixtures.
MinIO is available through the `object-storage` profile. Integration/E2E tests
reuse this topology; see [Compose](docker-compose.md) and
[testing](../development/testing.md) for isolated commands.
