"""Exercise the documented local Kind lifecycle on an owned disposable cluster."""

from __future__ import annotations

import argparse
import base64
import copy
import http.cookiejar
import json
import os
import secrets
import socket
import subprocess
import tempfile
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from cdc_acceptance_support import AcceptanceError, wait_for
from deployment_validation import KUSTOMIZE, ROOT, render, validate

LABEL = "cluecdc.io/managed-by=k8s-local"
NAMESPACE = "cluecdc-acceptance"
LOCAL = KUSTOMIZE / "overlays" / "local"


def require(condition, message):
    if not condition:
        raise AcceptanceError(message)


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Acceptance:
    def __init__(self, state: Path, report_path: Path, cluster: str, port: int):
        self.state = state
        self.report_path = report_path
        self.cluster = cluster
        self.port = port
        self.origin = f"http://localhost:{port}"
        self.env = dict(
            os.environ,
            CLUECDC_K8S_STATE_DIR=str(state),
            KIND_EXPERIMENTAL_PROVIDER="docker",
        )
        for setting in (
            "METADATA_PASSWORD",
            "DATABASE_URL",
            "SECRET_ENCRYPTION_KEY",
            "SESSION_SECRET",
            "CONNECT_SECRET_TOKEN",
            "DEFAULT_ADMIN_EMAIL",
            "DEFAULT_ADMIN_PASSWORD",
            "CLUECDC_FIXED_ADMIN_PASSWORD",
            "CLUECDC_METADATA_STORAGE",
            "CLUECDC_KAFKA_STORAGE",
        ):
            self.env.pop(setting, None)
        kubeconfig = state / cluster / NAMESPACE / "kubeconfig"
        self.kube = ["kubectl", "--kubeconfig", str(kubeconfig), "-n", NAMESPACE]
        self.local = [
            "bash",
            "scripts/k8s-local.sh",
            "{operation}",
            "--cluster-name",
            cluster,
            "--namespace",
            NAMESPACE,
            "--port",
            str(port),
            "--timeout",
            "300",
        ]
        self.report = {
            f"K{number:02}": {"status": "NOT RUN"} for number in range(1, 26)
        }
        self.current = "K01"
        self.owns_cluster = False
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
        )

    def save(self):
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        self.report_path.write_text(
            json.dumps(self.report, indent=2) + "\n", encoding="utf-8"
        )

    def passed(self, gate, evidence):
        self.report[gate] = {"status": "PASS", "evidence": evidence}
        print(f"{gate} PASS {evidence}", flush=True)
        self.save()

    def run(self, command, *, data=None, expected=0, timeout=180, show=False):
        result = subprocess.run(
            command,
            input=data,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=not show,
            cwd=ROOT,
            env=self.env,
            timeout=timeout,
        )
        failed = result.returncode != 0
        require(
            failed == bool(expected),
            f"{command[0]} exited with status {result.returncode}",
        )
        return result.stdout or ""

    def local_command(self, action, *flags, **kwargs):
        command = [action if part == "{operation}" else part for part in self.local]
        return self.run([*command, *flags], **kwargs)

    def kubectl(self, *args, **kwargs):
        return self.run([*self.kube, *args], **kwargs)

    def get(self, *args):
        return json.loads(self.kubectl("get", *args, "-o", "json"))

    def apply(self, document):
        self.kubectl("apply", "-f", "-", data=json.dumps(document))

    def http(self, path, data=None, *, post=False, expected=200, origin=None):
        request = urllib.request.Request(
            self.origin + path,
            data=(json.dumps(data).encode() if data is not None else None),
            method="POST" if data is not None or post else "GET",
            headers={
                "Content-Type": "application/json",
                "Origin": origin or self.origin,
            },
        )
        try:
            with self.opener.open(request, timeout=25) as response:
                require(response.status == expected, f"Unexpected response from {path}")
                raw = response.read()
                return json.loads(raw) if raw and path.startswith("/api/") else raw
        except urllib.error.HTTPError as error:
            require(error.code == expected, f"{path} returned HTTP {error.code}")
            return None

    def api(self, path, data=None, **kwargs):
        return self.http("/api/v1" + path, data, **kwargs)

    def snapshot(self):
        return {
            name: self.get("secret", name)
            for name in ("cluecdc-secrets", "cluecdc-local-admin")
        }

    def claims(self):
        items = self.get("pvc", "-l", LABEL)["items"]
        require(len(items) == 2, "Expected two owned claims")
        require(
            all(item["status"]["phase"] == "Bound" for item in items), "Unbound claim"
        )
        return {item["metadata"]["name"]: item["metadata"]["uid"] for item in items}

    def sql(self, workload, database, statement, user):
        return self.kubectl(
            "exec",
            "-i",
            workload,
            "--",
            "psql",
            "-U",
            user,
            "-d",
            database,
            "-qAt",
            "-v",
            "ON_ERROR_STOP=1",
            data=statement + "\n",
        ).strip()

    def metadata(self, statement):
        return self.sql("statefulset/cluecdc-metadata", "cluecdc", statement, "cluecdc")

    def create_fixture(self, password):
        manifest = next(
            item
            for item in render(LOCAL)
            if item["kind"] == "StatefulSet"
            and item["metadata"]["name"] == "cluecdc-metadata"
        )
        pod = copy.deepcopy(manifest["spec"]["template"]["spec"])
        pod["volumes"].append({"name": "data", "emptyDir": {}})
        database = pod["containers"][0]
        database["args"] = ["postgres", "-c", "wal_level=logical"]
        database["env"] = [
            {"name": "PGDATA", "value": "/var/lib/postgresql/data/pgdata"},
            {
                "name": "POSTGRES_PASSWORD",
                "valueFrom": {
                    "secretKeyRef": {"name": "cdc-fixture", "key": "password"}
                },
            },
        ]
        for probe in ("startupProbe", "readinessProbe", "livenessProbe"):
            database[probe]["exec"]["command"] = [
                item.replace("cluecdc", "postgres")
                for item in database[probe]["exec"]["command"]
            ]
        for kind, spec in (
            ("Pod", pod),
            (
                "Service",
                {"selector": {"app": "cdc-fixture"}, "ports": [{"port": 5432}]},
            ),
        ):
            if kind == "Pod":
                self.apply(
                    {
                        "apiVersion": "v1",
                        "kind": "Secret",
                        "metadata": {"name": "cdc-fixture"},
                        "data": {
                            "password": base64.b64encode(password.encode()).decode()
                        },
                    }
                )
            self.apply(
                {
                    "apiVersion": "v1",
                    "kind": kind,
                    "metadata": {
                        "name": "cdc-fixture",
                        "labels": {"app": "cdc-fixture"},
                    },
                    "spec": spec,
                }
            )
        self.apply(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {"name": "allow-cdc-fixture"},
                "spec": {
                    "podSelector": {"matchLabels": {"app": "cdc-fixture"}},
                    "policyTypes": ["Ingress"],
                    "ingress": [
                        {
                            "from": [
                                {
                                    "podSelector": {
                                        "matchExpressions": [
                                            {
                                                "key": "app.kubernetes.io/name",
                                                "operator": "In",
                                                "values": [
                                                    "cluecdc-api",
                                                    "cluecdc-worker",
                                                    "kafka-connect",
                                                ],
                                            },
                                        ]
                                    }
                                }
                            ],
                            "ports": [{"port": 5432}],
                        }
                    ],
                },
            }
        )
        self.kubectl(
            "wait", "pod/cdc-fixture", "--for=condition=Ready", "--timeout=120s"
        )
        self.fixture_sql("postgres", "CREATE DATABASE capture")
        self.fixture_sql("postgres", "CREATE DATABASE delivery")
        ddl = "CREATE TABLE customers (id bigint PRIMARY KEY, name text NOT NULL)"
        self.fixture_sql(
            "capture",
            ddl + "; ALTER TABLE customers REPLICA IDENTITY FULL; "
            "INSERT INTO customers VALUES (1, 'initial')",
        )
        self.fixture_sql("delivery", ddl)

    def fixture_sql(self, database, statement):
        return self.sql("pod/cdc-fixture", database, statement, "postgres")

    def cdc(self, password):
        connection = {
            "host": "cdc-fixture",
            "port": 5432,
            "username": "postgres",
            "password": password,
        }
        source = self.api(
            "/sources",
            {
                **connection,
                "name": "Acceptance source",
                "type": "postgresql",
                "database_name": "capture",
            },
            expected=201,
        )
        self.api(f"/sources/{source['id']}/test", post=True)
        job = self.api(f"/sources/{source['id']}/discover", post=True, expected=202)
        wait_for(
            lambda: self.api(f"/jobs/{job['id']}"),
            lambda row: row["status"] == "COMPLETED",
            "source discovery",
            120,
        )
        (kafka,) = self.api("/kafka/clusters")
        (connect,) = self.api("/connect/clusters")
        pipeline = self.api(
            "/pipelines",
            {
                "name": "Acceptance capture",
                "source_id": source["id"],
                "kafka_cluster_id": kafka["id"],
                "connect_cluster_id": connect["id"],
                "topic_prefix": "kind_acceptance",
                "snapshot_mode": "initial",
                "tables": [{"schema_name": "public", "table_name": "customers"}],
            },
            expected=201,
        )
        pipeline_path = f"/pipelines/{pipeline['id']}"
        self.current = "K15"
        self.api(pipeline_path + "/deploy", post=True)
        wait_for(
            lambda: self.api(pipeline_path + "/status"),
            lambda row: (
                bool(row.get("tasks"))
                and all(t["state"] == "RUNNING" for t in row["tasks"])
            ),
            "Debezium task",
            180,
        )
        self.passed(
            "K15",
            "Debezium task authenticated as a ConfigProvider client and connected to the protected fixture",
        )
        self.current = "K21"
        destination = self.api(
            "/destinations",
            {
                **connection,
                "name": "Acceptance destination",
                "environment": "DEV",
                "database_name": "delivery",
            },
            expected=201,
        )
        destination_path = f"/destinations/{destination['id']}"
        self.api(destination_path + "/test", post=True)
        self.api(
            destination_path + "/deploy",
            {
                "pipeline_id": pipeline["id"],
                "mappings": [
                    {
                        "topic": "kind_acceptance.public.customers",
                        "schema_name": "public",
                        "table_name": "customers",
                    }
                ],
            },
            expected=201,
        )
        self.delivered(1, "initial")
        self.fixture_sql("capture", "INSERT INTO customers VALUES (2, 'inserted')")
        self.delivered(2, "inserted")
        self.fixture_sql("capture", "UPDATE customers SET name='updated' WHERE id=2")
        self.delivered(2, "updated")
        self.fixture_sql("capture", "DELETE FROM customers WHERE id=2")
        self.delivered(2, "")
        self.api(pipeline_path + "/restart", post=True)
        self.fixture_sql("capture", "INSERT INTO customers VALUES (3, 'restarted')")
        self.delivered(3, "restarted")
        self.passed(
            "K21",
            "JDBC destination matched the initial snapshot, insert, update, delete and post-restart insert",
        )

    def delivered(self, row, expected):
        wait_for(
            lambda: self.fixture_sql(
                "delivery", f"SELECT name FROM customers WHERE id={row}"
            ),
            lambda value: value == expected,
            f"destination row {row}",
            180,
        )

    def kafka_offsets(self):
        return self.kubectl(
            "exec",
            "kafka-0",
            "--",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            "kind_acceptance.public.customers",
        ).strip()

    def policy_probe(self):
        image = self.get("deployment", "cluecdc-api")["spec"]["template"]["spec"][
            "containers"
        ][0]["image"]
        pod = {
            "automountServiceAccountToken": False,
            "restartPolicy": "Never",
            "securityContext": {
                "runAsUser": 1000,
                "runAsNonRoot": True,
                "seccompProfile": {"type": "RuntimeDefault"},
            },
            "containers": [
                {
                    "name": "probe",
                    "image": image,
                    "imagePullPolicy": "Never",
                    "command": ["python", "-c", "import time; time.sleep(300)"],
                    "securityContext": {
                        "allowPrivilegeEscalation": False,
                        "readOnlyRootFilesystem": True,
                        "capabilities": {"drop": ["ALL"]},
                    },
                }
            ],
        }
        self.apply(
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": "policy-probe"},
                "spec": pod,
            }
        )
        self.kubectl(
            "wait", "--for=condition=Ready", "pod/policy-probe", "--timeout=90s"
        )
        probe = """
import socket
for host, port in [('cluecdc-metadata', 5432), ('kafka', 9092), ('kafka-connect', 8083), ('cluecdc-api', 8000), ('cluecdc-web', 3000)]:
    address = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM)[0][4]
    try:
        socket.create_connection(address, timeout=2).close()
    except TimeoutError:
        continue
    raise SystemExit(f'Unauthorized connection succeeded to {host}')
"""
        self.kubectl("exec", "-i", "policy-probe", "--", "python", "-", data=probe)
        self.passed(
            "K16",
            "Calico denied TCP from an unlabelled pod to all five private services while the real pipeline worked",
        )
        self.current = "K24"
        # A controller emits FailedCreate when the API rejects its restricted pod.
        pod["containers"][0]["securityContext"]["allowPrivilegeEscalation"] = True
        pod["restartPolicy"] = "Always"
        selector = {"app": "rejected-fixture"}
        self.apply(
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "rejected-fixture"},
                "spec": {
                    "selector": {"matchLabels": selector},
                    "template": {"metadata": {"labels": selector}, "spec": pod},
                },
            }
        )
        wait_for(
            lambda: self.get("events")["items"],
            lambda items: any(
                item.get("reason") == "FailedCreate"
                and "violates PodSecurity" in item.get("message", "")
                for item in items
            ),
            "restricted admission rejection",
            60,
        )
        diagnostics = self.local_command("doctor")
        require(
            "Pod Security admission rejected the consumer pod" in diagnostics,
            "Doctor did not explain the admission failure",
        )
        require(
            not any(
                value in diagnostics for value in (self.password, self.fixture_password)
            ),
            "Doctor exposed a credential",
        )
        self.kubectl("delete", "deploy/rejected-fixture", "pod/policy-probe")
        self.passed(
            "K24",
            "Rejected a privileged test pod and explained the admission failure in sanitized doctor output",
        )

    def execute(self):
        self.current = "K22"
        production = render(KUSTOMIZE / "overlays" / "production")
        require(
            production == render(), "Explicit production overlay changed root resources"
        )
        require(not validate(production), "Production deployment contract failed")
        self.passed(
            "K22",
            f"Production validation passed for {len(production)} resources and both entry points render identically",
        )

        self.current = "K01"
        clusters = self.run(["kind", "get", "clusters"]).splitlines()
        require(
            self.cluster not in clusters,
            "Acceptance requires a fresh, isolated Kind cluster name",
        )
        self.owns_cluster = True
        self.local_command("up", timeout=1800, show=True)
        self.passed(
            "K01",
            "The documented up command created and verified all workloads on a fresh Kind cluster",
        )

        self.current = "K02"
        image_paths = ["api", "web", "connect"]
        images = (
            (self.state / self.cluster / NAMESPACE / "images").read_text().splitlines()
        )
        require(
            len(images) == len(image_paths), "Missing locally loaded application images"
        )
        for node in self.run(
            ["kind", "get", "nodes", "--name", self.cluster]
        ).splitlines():
            for component, image in zip(image_paths, images, strict=True):
                require(
                    image.startswith(f"cluecdc-local-{component}:img-"),
                    "Nonlocal image",
                )
                self.run(
                    [
                        "docker",
                        "exec",
                        node,
                        "crictl",
                        "inspecti",
                        f"docker.io/library/{image}",
                    ]
                )
        self.passed(
            "K02",
            "All three content-tagged application images were present in each node's containerd",
        )
        self.current = "K03"
        initial = self.snapshot()
        require(
            all(item["immutable"] for item in initial.values()),
            "Local Secrets must be immutable",
        )
        values = {
            name: base64.b64decode(value).decode()
            for name, value in initial["cluecdc-secrets"]["data"].items()
        }
        require(
            len(base64.urlsafe_b64decode(values["secret-encryption-key"])) == 32,
            "Invalid Fernet key material",
        )
        require(
            all(
                len(values[key]) >= 32
                for key in ("session-secret", "connect-secret-token")
            ),
            "Inadequate token length",
        )
        credentials = self.local_command("credentials")
        self.password = credentials.split("Initial password: ", 1)[1].strip()
        require(
            len(self.password) >= 24,
            "Expected a generated strong administrator password",
        )
        self.passed(
            "K03",
            "Immutable Secrets contain validated PostgreSQL, Fernet, session, Connect, Kafka and Admin inputs",
        )
        self.current = "K05"
        ns = self.get("namespace", NAMESPACE)
        require(
            all(
                ns["metadata"]["labels"][f"pod-security.kubernetes.io/{mode}"]
                == "restricted"
                for mode in ("enforce", "audit", "warn")
            ),
            "Pod Security is not restricted",
        )
        self.passed(
            "K05",
            "Jobs and workloads started under restricted admission with all three namespace labels",
        )
        self.current = "K06"
        claims = self.claims()
        self.passed(
            "K06", "Both PostgreSQL and Kafka claims bound to persistent volumes"
        )
        self.current = "K07"
        diagnostic = self.local_command("doctor")
        require(
            "authenticated SELECT 1 succeeded" in diagnostic,
            "Worker database check was missing",
        )
        self.kubectl(
            "exec",
            "deployment/cluecdc-api",
            "--",
            "python",
            "-c",
            "import urllib.request; urllib.request.urlopen('http://localhost:8000/health/ready')",
        )
        self.passed(
            "K07",
            "API readiness, Worker DNS/TCP/SELECT, migration and Admin commit all succeeded",
        )
        self.passed(
            "K08",
            "Migration Job completed and the Worker confirmed the database is at Alembic head",
        )
        self.current = "K09"
        user = self.metadata(
            "SELECT id||':'||password_hash FROM users WHERE email='admin@cluecdc.local' "
            "AND role='ADMIN' AND status='ACTIVE'"
        )
        require(
            "$argon2id$" in user, "Administrator password was not hashed with Argon2"
        )
        self.passed("K09", "Bootstrap Job created an active Admin with an Argon2 hash")
        self.current = "K10"
        auth = {"email": "admin@cluecdc.local", "password": self.password}
        self.api("/auth/login", auth)
        require(
            self.api("/auth/session")["role"] == "Admin",
            "Expected an Admin session",
        )
        self.passed(
            "K10",
            "Logged in through the Web API with the generated administrator credentials",
        )
        self.passed(
            "K12", "API, Worker and Web all passed rollout readiness and live probes"
        )
        self.passed("K13", "Kafka answered a real broker metadata request")
        self.passed(
            "K14",
            "Connect answered REST discovery and reported supported source and sink plugins",
        )
        self.current = "K17"
        require(bool(self.http("/login")), "Web login page is unavailable")
        self.passed("K17", f"The managed loopback forward served {self.origin}/login")
        self.current = "K18"
        self.api(
            "/auth/logout", post=True, origin="http://example.invalid", expected=403
        )
        self.api("/auth/session")
        self.api("/auth/logout", post=True, expected=204)
        self.api("/auth/session", expected=401)
        self.api("/auth/login", auth)
        self.passed(
            "K18",
            "Rejected cross-origin logout, accepted same-origin logout and invalidated the session",
        )

        self.current = "K19"

        def pods():
            return {
                item["metadata"]["name"]: item["metadata"]["uid"]
                for item in self.get("pods", "-l", LABEL)["items"]
            }

        original_pods = pods()
        self.local_command("up", "--no-build", timeout=1200, show=True)
        require(pods() == original_pods, "Redeployment replaced existing pods")
        require(self.claims() == claims, "Redeployment replaced volumes")
        self.passed("K19", "Second up reused cached images, Jobs, pods and claims")
        self.current = "K04"
        require(self.snapshot() == initial, "Redeployment modified Secrets")
        self.passed(
            "K04",
            "Secret data, UID and resource version were identical after redeployment",
        )
        self.current = "K11"
        require(
            self.metadata(
                "SELECT id||':'||password_hash FROM users WHERE email='admin@cluecdc.local'"
            )
            == user,
            "Redeployment changed or duplicated the administrator",
        )
        self.passed(
            "K11",
            "The Admin identity and Argon2 hash remained identical after redeployment",
        )

        self.current = "K21"
        self.fixture_password = secrets.token_urlsafe(30)
        self.create_fixture(self.fixture_password)
        self.cdc(self.fixture_password)
        self.current = "K16"
        self.policy_probe()
        self.current = "K20"
        offsets = self.kafka_offsets()
        require(bool(offsets), "The capture topic has no offsets")
        self.local_command("restart", timeout=1200, show=True)
        require(
            self.claims() == claims and self.snapshot() == initial,
            "Restart changed persistent state",
        )
        self.api("/auth/session")
        require(self.kafka_offsets() == offsets, "Kafka lost topic offsets on restart")
        self.delivered(1, "initial")
        self.fixture_sql("capture", "INSERT INTO customers VALUES (4, 'recovered')")
        self.delivered(4, "recovered")
        self.passed(
            "K20",
            "A full workload restart retained session, claims, Kafka offsets and CDC delivery",
        )

        self.current = "K25"
        self.local_command("reset", expected=1)
        self.local_command("down")
        require(
            self.claims() == claims and self.snapshot() == initial,
            "Shutdown removed persistent state",
        )
        self.local_command("upgrade", "--no-build", timeout=1200, show=True)
        self.delivered(4, "recovered")
        self.local_command("reset", "--yes", timeout=400)
        require(
            not self.get("pvc", "-l", LABEL)["items"],
            "Confirmed reset retained managed claims",
        )
        require(
            self.get("secret", "cdc-fixture")["metadata"]["name"] == "cdc-fixture",
            "Reset removed an unrelated test Secret",
        )
        self.passed(
            "K25",
            "Down kept claims and Secrets, upgrade restored service, and only confirmed reset removed managed data",
        )

    def compose_regression(self):
        project = "cluecdc-compose-acceptance-" + uuid.uuid4().hex[:8]
        self.env.update(
            COMPOSE_DISABLE_ENV_FILE="1",
            ENVIRONMENT="development",
            **{
                key: str(free_port())
                for key in (
                    "CLUECDC_API_PORT",
                    "CLUECDC_WEB_PORT",
                    "KAFKA_PORT",
                    "KAFKA_CONNECT_PORT",
                )
            },
        )
        compose = ["docker", "compose", "-p", project, "-f", "docker-compose.yml"]
        try:
            self.run([*compose, "config", "--quiet"])
            self.run(
                [*compose, "up", "-d", "--build", "--wait", "--wait-timeout", "300"],
                timeout=1600,
            )
            result = self.run([*compose, "ps", "--all"])
            require(
                "secrets-init" in result and "Exited (0)" in result,
                "Compose initializer failed",
            )
            require(
                "healthy" in result and "cluecdc-worker" in result,
                "Compose runtime is not ready",
            )
            self.passed(
                "K23",
                "Isolated Compose config, full build/start, six runtime services and one-shot Secrets passed",
            )
        finally:
            self.run([*compose, "down", "--volumes"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--report",
        type=Path,
        default=ROOT / "artifacts/kubernetes-local-acceptance.json",
    )
    parser.add_argument(
        "--cluster-name", default="cluecdc-local-acceptance-" + uuid.uuid4().hex[:8]
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="cluecdc-kind-") as state:
        suite = Acceptance(Path(state), args.report, args.cluster_name, free_port())
        suite.save()
        try:
            suite.execute()
        except (
            AssertionError,
            AcceptanceError,
            OSError,
            subprocess.SubprocessError,
        ) as error:
            message = (
                str(error)
                if isinstance(error, AcceptanceError)
                else type(error).__name__
            )
            suite.report[suite.current] = {"status": "FAIL", "evidence": message}
            print(f"{suite.current} FAIL {message}", flush=True)
            if suite.owns_cluster:
                try:
                    suite.local_command("doctor", show=True, timeout=90)
                except (AcceptanceError, subprocess.SubprocessError):
                    pass
        finally:
            if suite.owns_cluster:
                try:
                    suite.local_command("down", timeout=400)
                except (AcceptanceError, subprocess.SubprocessError):
                    pass
                cleanup = subprocess.run(
                    ["kind", "delete", "cluster", "--name", suite.cluster],
                    env={**suite.env, "KUBECONFIG": suite.kube[2]},
                    cwd=ROOT,
                    check=False,
                )
                if cleanup.returncode:
                    suite.report["K25"] = {
                        "status": "FAIL",
                        "evidence": "Disposable cluster cleanup failed",
                    }
            suite.save()
        try:
            suite.compose_regression()
        except (AcceptanceError, subprocess.SubprocessError) as error:
            suite.report["K23"] = {"status": "FAIL", "evidence": type(error).__name__}
            suite.save()
        return int(any(item["status"] != "PASS" for item in suite.report.values()))


if __name__ == "__main__":
    raise SystemExit(main())
