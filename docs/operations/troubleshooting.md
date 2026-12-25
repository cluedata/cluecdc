# Troubleshooting

For Kind, run `./scripts/k8s-local.sh doctor` with the cluster and namespace
options used for `up`. It checks Kind node images, Pod Security events, storage,
network policies, database authentication, migration status, Connect and local
Web access. `./scripts/k8s-local.sh logs` shows sanitized findings.
A Pending claim with `WaitForFirstConsumer` can be caused by pod admission or
scheduling. Check the owning StatefulSet events first.

Start with service state and sanitized logs:

```bash
docker compose ps
docker compose logs --tail 100 secrets-init metadata-db cluecdc-api kafka-connect kafka
curl http://localhost:8000/health
curl http://localhost:8000/ready
```

| Error or symptom           | Action                                                                                                     |
| -------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `SOURCE_AUTH_FAILED`       | Verify the database role/password and remember that changing `.env` does not rotate an initialized volume. |
| `SOURCE_UNAVAILABLE`       | Use a container DNS name from UI forms and check database health/network/TLS.                              |
| `DESTINATION_AUTH_FAILED`  | Verify the delivery role and target database.                                                              |
| `CONNECT_UNAVAILABLE`      | Check Connect health, URL, plugin startup, and Docker logs.                                                |
| `CONNECTOR_CONFIG_INVALID` | Review the redacted field diagnostics returned by validation.                                              |
| `KAFKA_UNAVAILABLE`        | Check broker listeners and use `kafka:29092` from containers.                                              |
| `SINK_PLUGIN_MISSING`      | Inspect Connect plugin discovery and rebuild the supplied Connect image.                                   |
| Pipeline `DEGRADED`        | Inspect connector tasks and the correlation/request ID in API logs.                                        |
| No recent changes          | Confirm topic offsets, create a source change, and inspect payloads directly with Kafka or at the destination. |
| `secrets-init` reports existing data | Recover the original values from the prior configuration or restore the matching `compose-secrets` volume. |
| `secrets-init` reports a conflict | Remove the conflicting override to use the stored value, or restore the override that matches it. |
| Metadata is unhealthy after upgrading | Check PostgreSQL logs for authentication errors and restore the original metadata password. |
| `SECRET_ENCRYPTION_KEY cannot decrypt existing metadata` | Restore the key that encrypted the database or its original secrets-volume backup. |
| API fails at startup       | Check the API logs and validate settings and JSON formatting in any `.env` overrides. |
| Warehouse current-state rejected | v0.3.2 enables append-only history only; do not silently substitute it for upsert.                  |
| Warehouse plugin missing   | Rebuild every Connect worker and inspect `/connector-plugins` for the pinned ClickHouse/BigQuery classes.   |
| Staged batch retrying      | Check the ledger error, object-storage prefix, warehouse availability, and destination batch marker.       |
| Staged batch terminal      | Correct credentials/schema/permissions, then use an explicit operator recovery path; offsets stay blocked. |

If a paused demo sink still receives rows, inspect
`http://localhost:8083/connectors` for an unmanaged/orphan sink left after an
earlier metadata reset. Review its configuration before explicitly deleting it;
ClueCDC never deletes unknown external connectors.

Do not paste an entire `.env`, connector configuration, payload, or unredacted
logs into an issue. Run `python scripts/verify-secrets.py` against a live demo
before sharing diagnostic artifacts.
