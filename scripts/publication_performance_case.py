"""Real Native collection publication fixture; the installed shared parent owns timing.

Warm requests retain a provisioned database and start with ready services. Each
request still receives the original server/store exits. Verification checks the
archive without source/upload scratch, then prepares the next fresh input and
ready services. Cold commands include their imports and service startup.
"""

from __future__ import annotations

import errno
import hashlib
import importlib
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import yaml

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from riverhog_client import (
    CollectionProducer,
    DeclaredPrimaryObservation,
    PrimaryScope,
    PrimaryStatePolicy,
    PrimaryStore,
    ProducerArtifactIdentity,
    ProducerFile,
)
from riverhog_protocol.artifact_identity import ArtifactId
from riverhog_provenance.providers import resolve_provenance_observer
from riverhog_provenance_contracts import ContractCatalog

if TYPE_CHECKING:
    from production_publication_profile import (
        POSTGRES_IMAGE,
        _configuration,
        _port,
        _ready,
        _receive,
        _request,
        _verify_payloads,
    )
    from publication_history_witness import WitnessApiClient, verify_history
else:
    from scripts.production_publication_profile import (
        POSTGRES_IMAGE,
        _configuration,
        _port,
        _ready,
        _receive,
        _request,
        _verify_payloads,
    )
    from scripts.publication_history_witness import WitnessApiClient, verify_history

HOST_ID = "urn:uuid:00000000-0000-4000-8000-000000000001"
OBSERVER = "a-riverhog-linux-provenance-observer"
MEMBERS = 16
MEMBER_BYTES = 65536
FILESYSTEM_MINIMUM_FREE_BYTES = 16 * 1024 * 1024


def _write(path: Path, value: Any) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True) + "\n")
    temporary.chmod(0o600)
    temporary.replace(path)


def _failure(error: BaseException) -> dict[str, Any]:
    """Retain bounded public source locations, never arbitrary exception details."""
    import traceback
    from collections import deque

    root = Path(__file__).resolve().parents[1]
    frames: deque[dict[str, Any]] = deque(maxlen=8)
    for frame, line in traceback.walk_tb(error.__traceback__):
        try:
            relative = Path(frame.f_code.co_filename).resolve().relative_to(root)
        except ValueError:
            module = frame.f_globals.get("__name__", "")
            if isinstance(module, str) and module.split(".", 1)[0] in {
                "riverhog_client",
                "riverhog_protocol",
                "riverhog_core",
            }:
                frames.append({"module": module, "line": line, "function": frame.f_code.co_name})
            continue
        frames.append({"file": relative.as_posix(), "line": line, "function": frame.f_code.co_name})
    chain = []
    sqlstates = set()
    current: BaseException | None = error
    for _ in range(4):
        if current is None:
            break
        chain.append(type(current).__name__)
        for source in (current, getattr(current, "orig", None)):
            state = getattr(source, "sqlstate", None)
            if (
                isinstance(state, str)
                and len(state) == 5
                and all(character in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ" for character in state)
            ):
                sqlstates.add(state)
        current = current.__cause__ or current.__context__
    status = getattr(error, "observed_status", None)
    if status is None:
        status = getattr(error, "status_code", None)
    return {
        "state": "failed",
        "error_type": type(error).__name__,
        "exception_types": chain,
        "sqlstates": sorted(sqlstates),
        "observed_status": status if type(status) is int and 400 <= status <= 599 else None,
        "source_frames": list(frames),
    }


def _record_server_failure(path: Path, database: Path, error: BaseException) -> None:
    """Keep the first unexpected server failure without copying database or request data."""
    if path.exists():
        return
    result = _failure(error)
    try:
        usage = shutil.disk_usage(database)
    except OSError:
        result["database_filesystem"] = {"observed": False}
    else:
        result["database_filesystem"] = {
            "observed": True,
            "total_bytes": usage.total,
            "used_bytes": usage.used,
            "available_bytes": usage.free,
        }
    _write(path, result)


def _features() -> dict[str, bool]:
    features = json.loads(os.environ.get("ALL_PERFORMANCE_FEATURES", "{}"))
    if (
        not isinstance(features, dict)
        or set(features) != {"progress", "resumability", "logging"}
        or any(type(value) is not bool for value in features.values())
    ):
        raise ValueError("publication requires an explicit boolean feature selection")
    if features["resumability"]:
        raise ValueError("publication has no additional optional resumability producer")
    return features


def _logging(features: dict[str, bool]) -> None:
    logging.disable(logging.NOTSET if features["logging"] else logging.CRITICAL + 1)
    if features["logging"]:
        logging.getLogger().setLevel(logging.INFO)


def _roots(work: Path) -> dict[str, Path]:
    prepared_storage = importlib.import_module("all_policy.performance.prepared_storage")
    resource = prepared_storage.inspect(work)
    if resource["errors"]:
        raise RuntimeError("publication requires the inspected prepared storage pair")
    return {key: Path(value) for key, value in resource["resource_roots"].items()}


class PublicationCase:
    """An owned disposable service fixture around the public production producer."""

    def __init__(
        self, subject: Path, work: Path, roots: dict[str, Path], *, load: bool = False
    ) -> None:
        self.subject, self.work, self.roots = subject, work, roots
        self.features = _features()
        if subject.resolve() != Path(__file__).resolve().parents[1]:
            raise ValueError("publication fixture source differs from its candidate")
        if not work.resolve().is_relative_to(roots["root_loop_a"].resolve()):
            raise ValueError("publication fixture work is outside its selected resource")
        self.children: list[tuple[str, subprocess.Popen[bytes]]] = []
        self.handles: list[Any] = []
        self.server: subprocess.Popen[bytes] | None = None
        self.store: subprocess.Popen[bytes] | None = None
        self.observer = resolve_provenance_observer(OBSERVER)
        self.environment = {
            key: value
            for key, value in os.environ.items()
            if key in {"PATH", "HOME", "LANG", "LC_ALL"}
        }
        self.environment.update(
            PYTHONDONTWRITEBYTECODE="1",
            TMPDIR=str(work / "tmp"),
            XDG_STATE_HOME=str(work / "state"),
            XDG_CONFIG_HOME=str(work / "config"),
            RIVERHOG_PROVENANCE_STATE_HOME=str(work / "state" / "provenance"),
            RIVERHOG_CONFIG=str(work / "server.yaml"),
            RIVERHOG_UPLOAD_FILE_CONCURRENCY="1",
            RIVERHOG_UPLOAD_FILE_WINDOW="1",
        )
        if load:
            data = json.loads((work / "fixture.json").read_text())
            if (
                data["roots"] != {k: str(v) for k, v in roots.items()}
                or data["features"] != self.features
            ):
                raise ValueError("publication fixture resource pair changed")
            self.container, self.store_port, self.server_port = (
                data["container"],
                data["store_port"],
                data["server_port"],
            )
            self.tools = {k: Path(v) for k, v in data["tools"].items()}
            pg_name = data["pg_name"]
            suffix = pg_name.removeprefix("riverhog-publication-case-")
            if (
                not pg_name.startswith("riverhog-publication-case-")
                or len(suffix) != 32
                or any(value not in "0123456789abcdef" for value in suffix)
                or self.container != pg_name
            ):
                raise ValueError("publication fixture container allocation changed")
            self.pg = roots["root_loop_b"] / pg_name
        else:
            work.mkdir(mode=0o700, parents=True, exist_ok=False)
            work.chmod(0o700)
            for name in ("tmp", "state", "config", "archive", "journal"):
                (work / name).mkdir(mode=0o700)
            identity = uuid4().hex
            self.container = "riverhog-publication-case-" + identity
            self.pg = roots["root_loop_b"] / ("riverhog-publication-case-" + identity)
            self.pg.mkdir(mode=0o700)
            self.store_port, self.server_port = _port(), _port()
            self.tools = {
                name: Path(subprocess.check_output(["mise", "which", name], text=True).strip())
                for name in ("age", "age-plugin-batchpass")
            }
            if (
                subprocess.check_output([str(self.tools["age"]), "--version"], text=True).strip()
                != "v1.3.1"
            ):
                raise ValueError("publication requires the pinned age implementation")
            _write(
                work / "fixture.json",
                {
                    "roots": {k: str(v) for k, v in roots.items()},
                    "features": self.features,
                    "pg_name": self.pg.name,
                    "container": self.container,
                    "store_port": self.store_port,
                    "server_port": self.server_port,
                    "tools": {k: str(v) for k, v in self.tools.items()},
                },
            )
        self.environment["PATH"] = os.pathsep.join(
            dict.fromkeys(
                [*(str(p.parent) for p in self.tools.values()), self.environment.get("PATH", "")]
            )
        )
        self.base_url = "http://127.0.0.1:" + str(self.server_port)
        if not load:
            self.record("allocation", {"container": self.container, "pg_name": self.pg.name})

    def command(self, argv: list[str | Path], name: str, *, timeout: int = 30) -> None:
        child = self.launch(argv, name)
        exit_status = child.wait(timeout=timeout)
        if exit_status != 0:
            self.record(name + "-failure", {"state": "failed", "exit_status": exit_status})
            raise RuntimeError("publication fixture command failed: " + name)
        try:
            os.killpg(child.pid, 0)
        except ProcessLookupError:
            return
        raise RuntimeError("publication fixture command descendants remain: " + name)

    def launch(
        self, argv: list[str | Path], name: str, *, environment: dict[str, str] | None = None
    ) -> subprocess.Popen[bytes]:
        log = (self.work / (name + ".log")).open("ab")
        self.handles.append(log)
        child = subprocess.Popen(
            [str(arg) for arg in argv],
            cwd=self.subject,
            env=self.environment if environment is None else environment,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.children.append((name, child))
        return child

    def provision(self) -> None:
        available = shutil.disk_usage(self.work / "archive").free
        required = FILESYSTEM_MINIMUM_FREE_BYTES + MEMBERS * MEMBER_BYTES
        self.record(
            "capacity",
            {
                "filesystem_minimum_free_bytes": FILESYSTEM_MINIMUM_FREE_BYTES,
                "archive_available_bytes_before_deployment": available,
                "fixture_payload_bytes": MEMBERS * MEMBER_BYTES,
            },
        )
        if available < required:
            raise RuntimeError("publication fixture archive capacity cannot preserve its reserve")
        for name in ("bootstrap", "browse", "passphrase", "adapter-token", "database-password"):
            path = self.work / name
            path.write_text(uuid4().hex + uuid4().hex)
            path.chmod(0o600)
        password = (self.work / "database-password").read_text()
        (self.work / "postgres.env").write_text(
            "POSTGRES_DB=riverhog\nPOSTGRES_USER=riverhog\nPOSTGRES_PASSWORD=" + password + "\n"
        )
        (self.work / "postgres.env").chmod(0o600)
        self.command(
            [
                "docker",
                "run",
                "-d",
                "--name",
                self.container,
                "--label",
                "riverhog.fixture=publication",
                "--cpus=1",
                "--memory=1g",
                "--memory-swap=1g",
                "--env-file",
                self.work / "postgres.env",
                "--publish",
                "127.0.0.1::5432",
                "--mount",
                "type=bind,src=" + str(self.pg) + ",dst=/var/lib/postgresql/data",
                POSTGRES_IMAGE,
            ],
            "postgres-start",
        )
        until = time.monotonic() + 20
        while time.monotonic() < until:
            status = subprocess.run(
                [
                    "docker",
                    "exec",
                    self.container,
                    "pg_isready",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "riverhog",
                    "-d",
                    "riverhog",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            if status.returncode == 0:
                break
            time.sleep(0.2)
        else:
            raise TimeoutError("publication database readiness")
        ports = json.loads(
            subprocess.check_output(
                [
                    "docker",
                    "inspect",
                    "--format",
                    "{{json .NetworkSettings.Ports}}",
                    self.container,
                ],
                text=True,
            )
        )
        port = int(ports["5432/tcp"][0]["HostPort"])
        (self.work / "database-url").write_text(
            "postgresql+psycopg://riverhog:" + password + "@127.0.0.1:" + str(port) + "/riverhog"
        )
        (self.work / "database-url").chmod(0o600)
        self.command(
            [
                "docker",
                "exec",
                self.container,
                "psql",
                "-U",
                "riverhog",
                "-d",
                "riverhog",
                "-c",
                "CREATE EXTENSION pg_trgm WITH SCHEMA public",
            ],
            "postgres-prerequisite",
        )
        config = _configuration(self.work, self.store_port)
        config["archive_execution"].update(forward_workers=1, forward_workers_per_target=1)
        config["throughput"].update(
            upload_prepare_concurrency=1,
            write_concurrency=1,
            upload_request_concurrency=1,
            age_derivation_concurrency=1,
        )
        config["logging_enabled"] = self.features["logging"]
        config["progress_reporting_enabled"] = self.features["progress"]
        (self.work / "server.yaml").write_text(yaml.safe_dump(config))
        self.record(
            "conditions",
            {
                "members": MEMBERS,
                "member_bytes": MEMBER_BYTES,
                "archive_scrypt_work_factor": 18,
                "archive_execution": config["archive_execution"],
                "throughput": config["throughput"],
                "client_upload_file_concurrency": 1,
                "client_upload_file_window": 1,
                "database_cpu_limit": 1,
                "database_memory_bytes": 1073741824,
                "filesystem_minimum_free_bytes": FILESYSTEM_MINIMUM_FREE_BYTES,
                "database_files": "root_loop_b",
                "archive_source_primary_journal_and_scratch_files": "root_loop_a",
                "transport": "loopback-HTTP-with-explicit-insecure-opt-in",
                "logging_enabled": self.features["logging"],
                "progress_reporting_enabled": self.features["progress"],
            },
        )
        self.command(
            [
                sys.executable,
                "-c",
                (
                    "from pathlib import Path;import sys;"
                    "from a_riverhog_filesystem_store.incarnation import provision_storage_root;"
                    "provision_storage_root(Path(sys.argv[1]))"
                ),
                self.work / "archive",
            ],
            "storage-provision",
        )
        self.command(
            [Path(sys.executable).parent / "riverhog-api", "state", "upgrade", "--json"],
            "schema-upgrade",
        )
        self.start_services()
        token = _request(
            self.base_url + "/v1/apps/publication-profile/keys",
            (self.work / "bootstrap").read_text(),
            {"access": [{"permission": "*", "resource": "*"}]},
        )["token"]
        (self.work / "client-token").write_text(token)
        (self.work / "client-token").chmod(0o600)
        self.prepare_input(0)

    def start_services(self) -> None:
        store_env = dict(
            self.environment,
            A_RIVERHOG_FILESYSTEM_STORE_ROOT=str(self.work / "archive"),
            A_RIVERHOG_FILESYSTEM_STORE_TOKEN_FILE=str(self.work / "adapter-token"),
            A_RIVERHOG_FILESYSTEM_STORE_MINIMUM_FREE_BYTES=f"{FILESYSTEM_MINIMUM_FREE_BYTES}B",
        )
        self.store = self.launch(
            [
                sys.executable,
                "-c",
                (
                    "import logging;logging.disable("
                    + ("0" if self.features["logging"] else "logging.CRITICAL+1")
                    + ");"
                    "from a_riverhog_filesystem_store.app import main;raise SystemExit(main())"
                ),
                "--port",
                str(self.store_port),
            ],
            "store",
            environment=store_env,
        )
        _ready("http://127.0.0.1:" + str(self.store_port) + "/health/ready", self.store)
        failure_path = (
            self.roots["root_loop_a"]
            / "publication-case-evidence"
            / self.work.parent.name
            / self.work.name
            / "server-failure.json"
        )
        code = (
            (
                "from riverhog_core.scratch_workspace import process_workspace;\n"
                "import sys,uvicorn;\n"
                "from riverhog_api.app import create_app;\n"
                "def observed_app():\n"
                " app=create_app()\n"
                " original=app.exception_handlers[Exception]\n"
                " async def failed(request,error):\n"
                "  try:\n"
                "   from pathlib import Path\n"
                "   from scripts.publication_performance_case import _record_server_failure\n"
                "   _record_server_failure(Path(sys.argv[1]),Path(sys.argv[2]),error)\n"
                "  except Exception:\n"
                "   pass\n"
                "  return await original(request,error)\n"
                " app.add_exception_handler(Exception,failed)\n"
                " return app\n"
                "with process_workspace():\n"
                " uvicorn.run(observed_app,factory=True,host='127.0.0.1',port="
            )
            + str(self.server_port)
            + ",workers=1,log_level="
            + (
                "'info',access_log=True)"
                if self.features["logging"]
                else "'critical',access_log=False)"
            )
        )
        self.server = self.launch(
            [sys.executable, "-c", code, str(failure_path), str(self.pg)], "server"
        )
        _ready(self.base_url + "/health/ready", self.server)

    def receive_services(self) -> None:
        for child in (self.server, self.store):
            if child is None:
                raise RuntimeError("publication original service receiver is absent")
            _receive(child)
            try:
                os.killpg(child.pid, 0)
            except ProcessLookupError:
                continue
            raise RuntimeError("publication original service descendants remain")

    def prepare_input(self, repeat: int) -> None:
        directory = self.work / ("input-" + str(repeat))
        directory.mkdir(mode=0o700)
        for member in range(MEMBERS):
            (directory / ("member-" + str(member) + ".bin")).write_bytes(
                bytes([member % 251]) * MEMBER_BYTES
            )

    def publish(self, repeat: int) -> dict[str, Any]:
        if _features() != self.features:
            raise ValueError("publication feature selection changed")
        if not self.features["logging"] and logging.root.manager.disable < logging.CRITICAL + 1:
            raise ValueError("publication core logging suppression is absent")
        activity = {"progress": 0, "resumability": 0, "logging": 0}

        class LogCount(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                activity["logging"] += 1

        def progress(_artifact: str, _received: int, _total: int) -> None:
            activity["progress"] += 1

        handler = LogCount()
        logging.getLogger().addHandler(handler)
        log_offsets = {
            name: (self.work / (name + ".log")).stat().st_size for name in ("server", "store")
        }
        original_environment = dict(os.environ)
        os.environ.update(self.environment)
        previous_temp = tempfile.tempdir
        tempfile.tempdir = str(self.work / "tmp")
        try:
            naming_view = "urn:uuid:" + str(uuid4())
            catalog = ContractCatalog((self.observer.contract,)).checkpoint_sha256()
            paths = sorted((self.work / ("input-" + str(repeat))).iterdir())
            identities, inputs = [], []
            for index, path in enumerate(paths):
                with path.open("rb") as stream:
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                artifact_id = ArtifactId(format(index + 1, "064x"))
                identities.append(
                    ProducerArtifactIdentity(artifact_id, path.stat().st_size, digest)
                )
                observation = DeclaredPrimaryObservation(
                    OBSERVER,
                    {"host_id": HOST_ID, "naming_view_id": naming_view},
                    catalog,
                    partial(
                        self.observer.observe_native_file,
                        path,
                        host_id=HOST_ID,
                        naming_view_id=naming_view,
                    ),
                )
                inputs.append(
                    ProducerFile(
                        path,
                        artifact_id,
                        materialization_hint=(path.name,),
                        observation=observation,
                    )
                )
            policy = PrimaryStatePolicy(
                scope=PrimaryScope(service="publication-fixture", account="publication-fixture")
            )
            api = WitnessApiClient(
                self.base_url, (self.work / "client-token").read_text(), allow_insecure_http=True
            )
            try:
                with PrimaryStore(
                    self.work / ("primary-" + str(repeat)),
                    allocation_id=uuid4().hex,
                    scope=policy.scope,
                    limits=policy.limits(),
                    initialize=True,
                ) as store:
                    producer = CollectionProducer(
                        api,
                        primary_store=store,
                        member_inventory=lambda: iter(identities),
                        producer_app="publication-fixture",
                        adapter_id="publication-fixture.native/v1",
                        adapter_version="1",
                        ingest_source="local-directory",
                        use_cache=False,
                        progress_reporting_enabled=self.features["progress"],
                    )
                    published = producer.publish_inputs(
                        inputs, source_event_id=uuid4().hex, progress=progress
                    )
                witness = api.witness()
                activity["progress"] += api.progress_fields
                nonterminal_statuses = api.nonterminal_statuses
            finally:
                api.close()
            receipt = {
                key: published.receipt[key]
                for key in (
                    "collection_id",
                    "state",
                    "custody",
                    "archive_storage_prefix",
                    "archive_root_sha256",
                    "archive_generation",
                    "files_total",
                    "bytes_total",
                )
            }
            if receipt["state"] != "finalized" or receipt["custody"]["state"] != "complete":
                raise RuntimeError("publication did not return finalized complete custody")
            self.receive_services()
            for name, offset in log_offsets.items():
                with (self.work / (name + ".log")).open("rb") as stream:
                    stream.seek(offset)
                    activity["logging"] += sum(bool(line.strip()) for line in stream)
            result = {
                "repeat": repeat,
                "receipt": receipt,
                "history": witness,
                "members": {str(i.artifact_id): (i.bytes, i.sha256) for i in identities},
                "original_services_received": True,
                "activity": activity,
                "nonterminal_status_responses": nonterminal_statuses,
            }
            _write(self.work / ("published-" + str(repeat) + ".json"), result)
            self.record("published-" + str(repeat), result)
            return result
        finally:
            logging.getLogger().removeHandler(handler)
            os.environ.clear()
            os.environ.update(original_environment)
            tempfile.tempdir = previous_temp

    def record(self, name: str, value: dict[str, Any]) -> None:
        directory = (
            self.roots["root_loop_a"]
            / "publication-case-evidence"
            / self.work.parent.name
            / self.work.name
        )
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        _write(directory / (name + ".json"), value)

    def verify(self, result: dict[str, Any], repeat: int) -> dict[str, Any]:
        if result["repeat"] != repeat or result["original_services_received"] is not True:
            raise ValueError("publication result has no matching original receiving")
        prefix = result["receipt"]["archive_storage_prefix"]
        if (
            not isinstance(prefix, str)
            or not prefix.startswith("archives/")
            or len(prefix.split("/")) != 2
            or not prefix.split("/")[1]
            or any(c not in "0123456789abcdef" for c in prefix.split("/")[1])
        ):
            raise ValueError("publication archive selection is invalid")
        if result["nonterminal_status_responses"] < 1:
            raise ValueError("publication did not witness live server progress selection")
        for feature, enabled in self.features.items():
            count = result["activity"][feature]
            if (enabled and count < 1) or (not enabled and count != 0):
                raise ValueError(
                    "publication optional producer activity differs from its selection"
                )
        shutil.rmtree(self.work / ("input-" + str(repeat)))
        shutil.rmtree(self.work / ("primary-" + str(repeat)))
        for name in ("tmp", "state", "journal"):
            shutil.rmtree(self.work / name)
            (self.work / name).mkdir(mode=0o700)
        materialized = self.work / ("materialized-" + str(repeat))
        recovered = self.work / ("recovered-" + str(repeat))
        binary = Path(sys.executable).parent
        self.command(
            [
                binary / "a-riverhog-filesystem-store-materialize",
                self.work / "archive",
                materialized,
                "--prefix",
                prefix + "/",
            ],
            "materialize",
        )
        archive = materialized.joinpath(*prefix.split("/"))
        _write(
            self.work / "passphrases.json",
            {"publication-profile-key-v1": (self.work / "passphrase").read_text()},
        )
        self.command(
            [
                binary / "a-riverhog-recovery-tool",
                archive,
                recovered,
                "--passphrases-file",
                self.work / "passphrases.json",
                "--age-command",
                self.tools["age"],
                "--expected-archive-root-sha256",
                result["receipt"]["archive_root_sha256"],
            ],
            "independent-recovery",
        )
        expected = {
            "member-" + str(i) + ".bin": hashlib.sha256(bytes([i % 251]) * MEMBER_BYTES).hexdigest()
            for i in range(MEMBERS)
        }
        _verify_payloads(recovered / "files", expected)
        facts = verify_history(
            recovered,
            result["history"],
            {key: tuple(value) for key, value in result["members"].items()},
        )
        if facts["members"] != MEMBERS:
            raise ValueError("publication fixture member count differs")
        _write(
            self.work / ("verified-" + str(repeat) + ".json"),
            {
                "history": facts,
                "source_and_upload_scratch_removed": True,
                "original_services_received": True,
            },
        )
        self.record(
            "verified-" + str(repeat),
            {
                "history": facts,
                "source_and_upload_scratch_removed": True,
                "original_services_received": True,
                "activity": result["activity"],
                "nonterminal_status_responses": result["nonterminal_status_responses"],
            },
        )
        shutil.rmtree(materialized)
        shutil.rmtree(recovered)
        return {"verified": True, "activity": result["activity"]}

    def close(self) -> None:
        failures = []
        for name, child in reversed(self.children):
            try:
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGINT)
                child.wait(timeout=10)
                try:
                    os.killpg(child.pid, 0)
                except ProcessLookupError:
                    continue
                raise RuntimeError("fixture child descendants remain")
            except (OSError, subprocess.TimeoutExpired, RuntimeError):
                failures.append(name)
        if failures:
            for handle in self.handles:
                handle.close()
            raise RuntimeError(
                "publication fixture original processes remain: " + ",".join(failures)
            )
        try:
            names = subprocess.check_output(
                [
                    "docker",
                    "container",
                    "ls",
                    "-a",
                    "--filter",
                    "name=^/" + self.container + "$",
                    "--format",
                    "{{.Names}}",
                ],
                text=True,
                timeout=10,
            ).splitlines()
            if names not in ([], [self.container]):
                raise ValueError("fixture container selection differs")
            if names:
                label = subprocess.check_output(
                    [
                        "docker",
                        "inspect",
                        "--format",
                        '{{index .Config.Labels "riverhog.fixture"}}',
                        self.container,
                    ],
                    text=True,
                    timeout=10,
                ).strip()
                mounts = json.loads(
                    subprocess.check_output(
                        ["docker", "inspect", "--format", "{{json .Mounts}}", self.container],
                        text=True,
                        timeout=10,
                    )
                )
                if label != "publication" or not any(
                    item["Source"] == str(self.pg)
                    and item["Destination"] == "/var/lib/postgresql/data"
                    for item in mounts
                ):
                    raise ValueError("fixture container ownership differs")
                evidence = (
                    self.roots["root_loop_a"]
                    / "publication-case-evidence"
                    / self.work.parent.name
                    / self.work.name
                )
                if (evidence / "server-failure.json").is_file():
                    control = importlib.import_module("scripts.publication_workflow_control")
                    if not (evidence / "database-failure.json").exists():
                        try:
                            self.record(
                                "database-failure", control.database_failure(self.container)
                            )
                        except OSError:
                            pass
                self.command(["docker", "stop", "--time=10", self.container], "postgres-stop")
                status = subprocess.check_output(
                    ["docker", "inspect", "--format", "{{.State.ExitCode}}", self.container],
                    text=True,
                ).strip()
                self.command(["docker", "rm", self.container], "postgres-remove")
                if status != "0":
                    failures.append("postgres-exit")
            if self.pg.exists():
                if self.pg.parent != self.roots["root_loop_b"] or not self.pg.name.startswith(
                    "riverhog-publication-case-"
                ):
                    raise ValueError("fixture cleanup selection differs")
                try:
                    self.pg.rmdir()
                except OSError as error:
                    if error.errno not in {errno.ENOTEMPTY, errno.EEXIST}:
                        raise
                    self.command(
                        [
                            "docker",
                            "run",
                            "--rm",
                            "--network=none",
                            "--mount",
                            "type=bind,src=" + str(self.pg) + ",dst=/cleanup",
                            "--entrypoint",
                            "sh",
                            POSTGRES_IMAGE,
                            "-c",
                            "find /cleanup -mindepth 1 -delete",
                        ],
                        "postgres-data-remove",
                    )
                    self.pg.rmdir()

        except (OSError, subprocess.TimeoutExpired, subprocess.CalledProcessError, RuntimeError):
            failures.append("postgres-cleanup")
        finally:
            for handle in self.handles:
                handle.close()
        if failures:
            raise RuntimeError("publication fixture cleanup did not receive: " + ",".join(failures))


def prepare(subject: str, work: str) -> PublicationCase:
    _logging(_features())
    context = PublicationCase(Path(subject), Path(work) / "fixture", _roots(Path(work)))
    try:
        context.provision()
        return context
    except BaseException as error:
        context.record("preparation-failure", _failure(error))
        context.close()
        raise


def run(context: PublicationCase, repeat: int) -> dict[str, Any]:
    try:
        return context.publish(repeat)
    except BaseException as error:
        context.record(
            "publication-failure-" + str(repeat),
            _failure(error),
        )
        context.close()
        raise


def verify(context: PublicationCase, result: dict[str, Any], repeat: int) -> dict[str, Any]:
    try:
        witness = context.verify(result, repeat)
        if repeat < 2:
            context.prepare_input(repeat + 1)
            context.start_services()
        return witness
    except BaseException as error:
        context.record(
            "verification-failure-" + str(repeat),
            _failure(error),
        )
        context.close()
        raise


def close(context: PublicationCase) -> None:
    context.close()


def main() -> None:
    mode, subject, work, repeat_text = sys.argv[1:]
    _logging(_features())
    repeat = int(repeat_text)
    directory = Path(work) / ("cold-" + str(repeat))
    roots = _roots(Path(work))
    context = PublicationCase(Path(subject), directory, roots, load=mode != "prepare")
    if mode == "prepare":
        try:
            context.provision()
            context.receive_services()
        except BaseException as error:
            context.record("preparation-failure", _failure(error))
            context.close()
            raise
    elif mode == "run":
        try:
            context.start_services()
            context.publish(0)
        except BaseException as error:
            context.record("publication-failure-0", _failure(error))
            context.close()
            raise
    elif mode == "verify":
        try:
            result = json.loads((directory / "published-0.json").read_text())
            witness = context.verify(result, 0)
        finally:
            context.close()
        print(json.dumps(witness))
    else:
        raise ValueError("unknown publication fixture mode")


if __name__ == "__main__":
    main()
