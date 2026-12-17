#!/usr/bin/env python3
"""Infrastructure-only tools. Run from project root with .venv Python."""
import argparse
import csv
import io
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from dotenv import load_dotenv
from jsonschema import Draft202012Validator, FormatChecker, ValidationError

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
MANIFEST = ROOT / "infrastructure/kafka/topics.json"
PROFILES = ["docker", "compose", "--profile", "streaming", "--profile", "lakehouse", "--profile", "ui"]
EVIDENCE = ROOT / "evidence/runtime"
def now():
    return datetime.now(timezone.utc).isoformat()
def port(name, default):
    return int(os.environ.get(name, default))
def url(name, default):
    return f"http://127.0.0.1:{port(name, default)}"
REGISTRY = url("REGISTRY_HOST_PORT", 8081)
FLINK = url("FLINK_HOST_PORT", 8082)
REST = url("ICEBERG_HOST_PORT", 8181)
TRINO = url("TRINO_HOST_PORT", 8083)
OBJECT_STORE = url("MINIO_HOST_PORT", 9000)
KAFKA = f"localhost:{port('KAFKA_HOST_PORT', 9092)}"
def require(condition, message):
    if not condition:
        raise RuntimeError(message)
def http(endpoint, payload=None, method=None, headers=None, timeout=15):
    hdr = {"Content-Type": "application/json", **(headers or {})}
    req = Request(endpoint, data=None if payload is None else json.dumps(payload).encode(), headers=hdr, method=method)
    with urlopen(req, timeout=timeout) as res:
        raw = res.read()
        return json.loads(raw) if raw.strip() else {}
def object_store_healthy():
    # RustFS health responses need not be JSON; only successful HTTP status matters.
    with urlopen(OBJECT_STORE + "/health", timeout=5) as res:
        return 200 <= res.status < 300
def sh(args, timeout=120, check=True, input_text=None):
    result = subprocess.run(args, cwd=ROOT, input=input_text, text=True, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f"Command failed: {' '.join(args)}\n{result.stderr[-3000:]}\n{result.stdout[-1500:]}")
    return result
def dc(*args, **kwargs):
    return sh(PROFILES + list(args), **kwargs)
def until(label, fn, seconds=120, pause=2):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            result = fn()
            if result:
                return result
        except Exception as exc:
            last = type(exc).__name__ + ": " + str(exc)[:300]
        time.sleep(pause)
    raise RuntimeError(f"Timed out waiting for {label}. Last error: {last}")
def evidence(name, data):
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    p = EVIDENCE / f"{name}.json"
    p.write_text(json.dumps({"timestamp": now(), **data}, indent=2, default=str) + "\n")
    print(f"Evidence: {p.relative_to(ROOT)}")
def admin():
    from confluent_kafka.admin import AdminClient
    return AdminClient({"bootstrap.servers": KAFKA, "socket.timeout.ms": 5000})
def manifest():
    return json.loads(MANIFEST.read_text())
def validate_contracts():
    n = 0
    for path in sorted((ROOT / "contracts/schemas").glob("*_v1.schema.json")):
        schema = json.loads(path.read_text())
        sample = json.loads((ROOT / "contracts/examples" / path.name.replace(".schema.json", ".json")).read_text())
        Draft202012Validator.check_schema(schema)
        v = Draft202012Validator(schema, format_checker=FormatChecker())
        v.validate(sample)
        require(not v.is_valid({k: x for k, x in sample.items() if k != "event_id"}), "Missing ID accepted")
        require(not v.is_valid({**sample, "unexpected_field": True}), "Unknown field accepted")
        n += 1
    require(n == 17, f"Expected 17 M0 schemas, found {n}")
    print(f"PASS: {n} schemas and fixtures; invalid controls rejected before Kafka.")
def preflight():
    require(sh(["docker", "info"], check=False).returncode == 0, "Docker engine unavailable. Start Colima or Docker Desktop.")
    print(sh(["docker", "compose", "version"]).stdout.strip())
    info = json.loads(sh(["docker", "info", "--format", "{{json .}}"]).stdout)
    disk = shutil.disk_usage(ROOT)
    print(f"Host: {platform.machine()}, Docker: {info['Architecture']}, CPUs: {info['NCPU']}, RAM: {info['MemTotal']/2**30:.1f} GiB")
    print(f"Host free disk: {disk.free/2**30:.1f} GiB. Check Docker VM filesystem separately.")
    if info["MemTotal"] < 12 * 2**30 or disk.free < 30 * 2**30:
        print("WARNING: less than 12 GiB Docker RAM or 30 GiB host disk; start core first.")
    dc("config", "--quiet")
    validate_contracts()
    evidence("preflight", {"status": "PASS", "architecture": info["Architecture"], "cpus": info["NCPU"], "docker_ram_bytes": info["MemTotal"], "host_disk_free_bytes": disk.free})
def provision():
    from confluent_kafka.admin import NewTopic, ConfigResource, ResourceType
    validate_contracts()
    a = admin()
    until("Kafka broker", lambda: a.list_topics(timeout=5).brokers)
    current = a.list_topics(timeout=10).topics
    rows = manifest()
    new = [NewTopic(t["name"], num_partitions=t["partitions"], replication_factor=1,
           config={"cleanup.policy": t["cleanup"], **({"retention.ms": "86400000" if t["name"].startswith("gridpulse.smoke.") else "604800000"} if t["cleanup"] == "delete" else {})})
           for t in rows if t["name"] not in current]
    for name, f in (a.create_topics(new, operation_timeout=30).items() if new else []):
        f.result(timeout=40)
        print("Created", name)
    meta = a.list_topics(timeout=10).topics
    resources = [ConfigResource(ResourceType.TOPIC, t["name"]) for t in rows]
    config = a.describe_configs(resources, request_timeout=15)
    for t, resource in zip(rows, resources):
        m = meta[t["name"]]
        require(m.error is None and len(m.partitions) == t["partitions"], "Partition mismatch: " + t["name"])
        require(all(len(p.replicas) == 1 for p in m.partitions.values()), "Replication mismatch: " + t["name"])
        c = config[resource].result(timeout=20)
        require(c["cleanup.policy"].value == t["cleanup"], "Cleanup policy mismatch: " + t["name"])
        if t["cleanup"] == "delete":
            want = "86400000" if t["name"].startswith("gridpulse.smoke.") else "604800000"
            require(c["retention.ms"].value == want, "Retention mismatch: " + t["name"])
    until("Schema Registry", lambda: isinstance(http(REGISTRY + "/subjects"), list))
    subjects = {}
    for t in rows:
        if not t["schema"]:
            continue
        subject = t["name"] + "-value"
        schema = (ROOT / "contracts/schemas" / t["schema"]).read_text()
        http(REGISTRY + "/config/" + subject, {"compatibility": "BACKWARD"}, "PUT")
        r = http(REGISTRY + "/subjects/" + subject + "/versions", {"schemaType": "JSON", "schema": schema})
        registered = http(REGISTRY + "/subjects/" + subject + "/versions/latest")
        # Order-independent comparison against actual registered definition.
        require(json.loads(registered["schema"]) == json.loads(schema), "Registry definition mismatch: " + subject)
        subjects[subject] = r["id"]
    evidence("provision", {"status": "PASS", "topics": len(rows), "business_topics": 18, "subjects": subjects})
    print(f"PASS: {len(rows)} topics (18 business + 3 isolated smoke), {len(subjects)} registered subjects.")
def health(core=False):
    checks = {
        "kafka": lambda: bool(admin().list_topics(timeout=5).brokers),
        "registry": lambda: isinstance(http(REGISTRY + "/subjects"), list),
    }
    if not core:
        checks.update({
            "object-store": object_store_healthy,
            "iceberg": lambda: isinstance(http(REST + "/v1/config"), dict),
            "trino": lambda: not http(TRINO + "/v1/info").get("starting", True),
            "flink": lambda: http(FLINK + "/overview").get("taskmanagers", 0) >= 1,
        })
    for name, check in checks.items():
        until(name, check, seconds=180)
        print("PASS:", name)
    evidence("health-core" if core else "health", {"status": "PASS", "services": list(checks)})
def produce(topic, payload):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "acks": "all", "message.timeout.ms": 15000})
    results = []
    p.produce(topic, value=payload.encode(), on_delivery=lambda err, msg: results.append(err))
    require(p.flush(20) == 0 and results == [None], "Kafka delivery failed")
def publish_meter_fixture(record):
    schema = json.loads((ROOT / "contracts/schemas/meter_reading_v1.schema.json").read_text())
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(record)
    # Deliberately publish only to isolated M1 smoke input, not meter business topics.
    produce("gridpulse.smoke.in.v1", json.dumps(record, allow_nan=False))
def contract_smoke():
    record = json.loads((ROOT / "contracts/examples/meter_reading_v1.json").read_text())
    record["run_id"] = str(uuid.uuid4())
    record["event_id"] = "m1-" + uuid.uuid4().hex
    invalid = {k:v for k,v in record.items() if k != "event_id"}
    try:
        publish_meter_fixture(invalid)
    except ValidationError:
        pass
    else:
        raise RuntimeError("Invalid meter event was accepted")
    publish_meter_fixture(record)
    expected = json.dumps(record, allow_nan=False)
    prefix = '{"run_id": "' + record["run_id"] + '"'
    until("one valid JSON record; no rejected record", lambda: read_committed("gridpulse.smoke.in.v1", prefix) == [expected], seconds=60)
    evidence("contract-smoke", {"status":"PASS", "run_id":record["run_id"], "schema":"meter_reading_v1", "invalid_rejected":True})
    print("PASS: local producer rejected invalid schema; one plain JSON fixture round-tripped through Kafka.")
def read_committed(topic, prefix, seconds=6):
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "m1-read-" + uuid.uuid4().hex,
                  "auto.offset.reset": "earliest", "enable.auto.commit": False, "isolation.level": "read_committed"})
    c.subscribe([topic])
    found = []
    end = time.monotonic() + seconds
    try:
        while time.monotonic() < end:
            m = c.poll(.5)
            if m is None:
                continue
            if m.error():
                raise RuntimeError(str(m.error()))
            value = m.value().decode()
            if value.startswith(prefix):
                found.append(value)
    finally:
        c.close()
    return found
def jobs():
    return http(FLINK + "/jobs/overview")["jobs"]
def by_name(name):
    return next((j for j in jobs() if j["name"] == name and j["state"] not in ("CANCELED", "FAILED", "FINISHED")), None)
def get_job(name):
    return until(name, lambda: by_name(name), seconds=90)["jid"]
def running(jid):
    return http(FLINK + "/jobs/" + jid)["state"] == "RUNNING"
def checkpoint(jid):
    x = http(FLINK + "/jobs/" + jid + "/checkpoints")
    latest = x.get("latest", {}).get("completed")
    return latest if latest and (latest.get("external_path") or "").startswith("s3://flink-state/") else None
def ensure_idle():
    active = [j["name"] for j in jobs() if j["state"] not in ("FAILED", "CANCELED", "FINISHED")]
    require(not active, "Smoke tests restart local services. Stop active Flink jobs first: " + ", ".join(active))
def cancel(jid):
    if jid:
        result = dc("exec", "-T", "flink-jobmanager", "/opt/flink/bin/flink", "cancel", jid, check=False)
        if result.returncode:
            print(f"WARNING: cancel {jid} failed; inspect Flink UI and cancel manually.")
def kafka_smoke():
    ensure_idle()
    contract_smoke()
    run = uuid.uuid4().hex
    name = "m1-kafka-" + run
    job = None
    try:
        dc("exec", "-T", "flink-jobmanager", "/opt/flink/bin/flink", "run", "-d", "-c", "com.gridpulse.smoke.KafkaSmokeJob",
            "/opt/flink/usrlib/infra-smoke.jar", run, timeout=120)
        job = get_job(name)
        until("Flink RUNNING", lambda: running(job))
        produce("gridpulse.smoke.in.v1", run + ":before")
        until("read_committed output", lambda: read_committed("gridpulse.smoke.out.v1", run + ":") == [run + ":before"], seconds=100)
        ck = until("durable S3 checkpoint", lambda: checkpoint(job), seconds=90)
        print("PASS: transactional Kafka output, S3 checkpoint", ck["id"])
        # TaskManager-only restart, not JobManager HA. Scope: dedicated local demo.
        require(not any(j["state"] == "RUNNING" and j["jid"] != job for j in jobs()), "Other jobs running; refuse shared TaskManager restart")
        dc("restart", "flink-taskmanager", timeout=90)
        restored = until("checkpoint restore", lambda: http(FLINK + "/jobs/" + job + "/checkpoints").get("latest", {}).get("restored"), seconds=150)
        require(restored["id"] >= ck["id"], "Restored checkpoint predates the verified durable checkpoint")
        until("RUNNING after restart", lambda: running(job), seconds=120)
        produce("gridpulse.smoke.in.v1", run + ":after")
        expected = [run + ":before", run + ":after"]
        until("two unique committed messages", lambda: read_committed("gridpulse.smoke.out.v1", run + ":") == expected, seconds=120)
        confirmed_job = job
        cancel(job)
        until("job canceled", lambda: http(FLINK + "/jobs/" + confirmed_job)["state"] == "CANCELED")
        job = None
        ensure_idle()
        dc("restart", "kafka", timeout=90)
        until("Kafka restarted", lambda: admin().list_topics(timeout=5).brokers)
        until("committed records persisted", lambda: read_committed("gridpulse.smoke.out.v1", run + ":") == expected, seconds=100)
        evidence("kafka-smoke", {"status": "PASS", "job_id": confirmed_job, "run_id": run, "checkpoint": ck, "restored": restored, "messages": expected, "broker_restart": "PASS"})
        print("PASS: TaskManager restarted, checkpoint restored; two unique committed messages.")
    finally:
        try:
            cancel(job or (by_name(name) or {}).get("jid"))
        except Exception as exc:
            print("WARNING: smoke job cleanup could not be confirmed:", type(exc).__name__)
def trino_sql(query):
    r = dc("exec", "-T", "trino", "trino", "--server", "http://localhost:8080", "--user", "gridpulse",
           "--output-format", "CSV", "--execute", query, timeout=60)
    return list(csv.reader(io.StringIO(r.stdout)))
def lake_smoke():
    ensure_idle()
    run = uuid.uuid4().hex
    name = "m1-lake-" + run
    table = "events_" + run
    tpl = (ROOT / "infrastructure/iceberg/smoke.sql").read_text()
    sql = tpl.replace("__RUN__", run).replace("__TABLE__", table)
    job = None
    try:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "smoke.sql"
            path.write_text(sql)
            dest = "/tmp/m1-" + run + ".sql"
            dc("cp", str(path), "flink-jobmanager:" + dest)
            result = dc("exec", "-T", "flink-jobmanager", "/opt/flink/bin/sql-client.sh", "-f", dest, timeout=150)
            if "[ERROR]" in result.stdout or "[ERROR]" in result.stderr:
                raise RuntimeError("SQL Client error: " + (result.stdout + result.stderr)[-4000:])
        job = get_job(name)
        until("Iceberg streaming insert running", lambda: running(job))
        produce("gridpulse.smoke.lake.v1", run + ":lake")
        query = f"SELECT payload FROM iceberg.m1_smoke.{table}"
        until("Iceberg row visible via Trino", lambda: trino_sql(query) == [[run + ":lake"]], seconds=150)
        ck = until("archive checkpoint", lambda: checkpoint(job), seconds=90)
        confirmed_job = job
        cancel(job)
        until("archive job canceled", lambda: http(FLINK + "/jobs/" + confirmed_job)["state"] == "CANCELED")
        job = None
        ensure_idle()
        # Recreate RustFS and catalogue, not just restart, to test the named data volumes.
        dc("up", "-d", "--force-recreate", "--no-deps", "minio", timeout=120)
        until("RustFS restarted", object_store_healthy, seconds=120)
        dc("up", "-d", "--force-recreate", "--no-deps", "iceberg-rest", timeout=120)
        until("REST catalogue restarted", lambda: isinstance(http(REST + "/v1/config"), dict), seconds=120)
        # Restart Trino as well so the result cannot come from its in-memory metadata cache.
        dc("restart", "trino", timeout=90)
        until("Trino restarted", lambda: not http(TRINO + "/v1/info").get("starting", True), seconds=180)
        require(trino_sql(query) == [[run + ":lake"]], "Table or row not persistent after restart")
        evidence("lake-smoke", {"status": "PASS", "run_id": run, "table": "iceberg.m1_smoke." + table, "checkpoint": ck, "rows": [[run + ":lake"]]})
        print("PASS: Kafka → Flink streaming SQL → Iceberg/RustFS → Trino; catalogue and Trino restart preserved row.")
    finally:
        try:
            cancel(job or (by_name(name) or {}).get("jid"))
        except Exception as exc:
            print("WARNING: smoke job cleanup could not be confirmed:", type(exc).__name__)
def astra_smoke():
    endpoint = os.environ.get("ASTRA_DB_API_ENDPOINT", "").rstrip("/")
    token = os.environ.get("ASTRA_DB_APPLICATION_TOKEN", "")
    keyspace = os.environ.get("ASTRA_DB_KEYSPACE", "gridpulse")
    require(endpoint.startswith("https://") and token and re.fullmatch(r"[A-Za-z0-9_]+", keyspace), "Set valid Astra endpoint, token and existing sandbox keyspace in .env")
    require(os.environ.get("ASTRA_SMOKE_ALLOW_WRITES", "").lower() == "yes", "Set ASTRA_SMOKE_ALLOW_WRITES=yes only for your own demo sandbox.")
    base = endpoint + "/api/json/v1/" + keyspace
    table = "m1_smoke_versions"
    run = uuid.uuid4().hex
    def api(payload, table_path=False):
        # Never print the token, endpoint, raw response headers, or remote error payload.
        try:
            r = http(base + ("/" + table if table_path else ""), payload, headers={"Token": token}, timeout=30)
        except HTTPError as exc:
            raise RuntimeError(f"Astra HTTP {exc.code} for {next(iter(payload))}; verify permissions/keyspace.") from None
        except Exception as exc:
            raise RuntimeError(f"Astra transport error ({type(exc).__name__})") from None
        require(not r.get("errors"), "Astra Data API rejected " + next(iter(payload)) + "; check table schema/permissions in sandbox.")
        return r
    existing = api({"listTables": {"options": {"explain": False}}})["status"]["tables"]
    if table not in existing:
        api({"createTable": {"name": table, "definition": {
             "columns": {"run_id": "text", "asset_id": "text", "revision": "int", "value": "double"},
             "primaryKey": {"partitionBy": ["run_id", "asset_id"], "partitionSort": {"revision": -1}}}}})
    pk = {"run_id": run, "asset_id": "MTR-SMOKE"}
    rows = [{**pk, "revision": i, "value": float(i)} for i in range(1, 26)]
    api({"insertMany": {"documents": rows}}, True)
    api({"insertOne": {"document": rows[0]}}, True)   # late old revision and exact retry
    api({"insertOne": {"document": rows[-1]}}, True)
    def find(filter_, options=None):
        return api({"find": {"filter": filter_, "sort": {"revision": -1}, "options": options or {}}}, True)["data"]
    require(find(pk, {"limit": 1})["documents"][0]["revision"] == 25, "Latest revision regressed")
    require([r["revision"] for r in find({**pk, "revision": {"$gte": 23}})["documents"]] == [25,24,23], "Clustering range/sort failed")
    data = find(pk)
    values = [r["revision"] for r in data["documents"]]
    pages = 1
    seen = set()
    while data.get("nextPageState"):
        state = data["nextPageState"]
        require(state not in seen and pages < 10, "Pagination repeated or exceeded bound")
        seen.add(state)
        data = find(pk, {"pageState": state})
        values.extend(r["revision"] for r in data["documents"])
        pages += 1
    require(values == list(range(25,0,-1)) and pages > 1, "Pagination/dedup/order failed")
    evidence("astra-smoke", {"status": "PASS", "table": table, "run_id": run, "rows": len(values), "pages": pages, "latest_revision": values[0]})
    print(f"PASS: Astra Data API, immutable revisions, range query, {pages} pages, exact retry and older revision did not regress state.")
def record_versions():
    result = dc("config", "--images").stdout.splitlines() + ["flink:1.20.2-scala_2.12-java17", "maven:3.9.9-eclipse-temurin-17"]
    images = {}
    for image in sorted(set(result)):
        raw = sh(["docker", "image", "inspect", image], check=False)
        if raw.returncode:
            images[image] = {"status": "NOT_LOCAL"}
        else:
            x = json.loads(raw.stdout)[0]
            images[image] = {"id": x["Id"], "digests": x.get("RepoDigests", []), "architecture": x["Architecture"]}
    jar_hashes = dc("exec", "-T", "flink-jobmanager", "sh", "-c",
                    "sha256sum /opt/flink/lib/flink-sql-connector-kafka-*.jar /opt/flink/lib/iceberg-*.jar /opt/flink/lib/hadoop-client-*.jar /opt/flink/usrlib/infra-smoke.jar").stdout.splitlines()
    evidence("versions", {"status": "RECORDED", "images": images, "jar_sha256": jar_hashes,
                           "python_packages": sh([sys.executable, "-m", "pip", "freeze"]).stdout.splitlines()})
def verify():
    evidence("T30", {"status": "RUNNING"})
    try:
        preflight()
        health()
        provision()
        kafka_smoke()
        lake_smoke()
        astra_smoke()
        record_versions()
    except Exception:
        evidence("T30", {"status": "FAIL", "note": "See terminal output and per-step evidence; do not mark M1 passed."})
        raise
    evidence("T30", {"status": "PASS", "note": "Local smoke gates only; no production guarantees."})
    print("PASS: M1 infrastructure acceptance gate T30.")
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=["contracts","preflight","provision","health-core","health","kafka-smoke","lake-smoke","astra-smoke","versions","verify"])
    cmd=p.parse_args().command
    tasks={"contracts": validate_contracts, "preflight": preflight, "provision": provision, "health-core": lambda:health(True),
           "health":health, "kafka-smoke":kafka_smoke, "lake-smoke":lake_smoke,
           "astra-smoke":astra_smoke, "versions":record_versions, "verify":verify}
    try:
        tasks[cmd]()
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    return 0
if __name__=="__main__":
    sys.exit(main())
