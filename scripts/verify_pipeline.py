#!/usr/bin/env python3
"""Verify the packaged pipeline with disposable Docker resources; no cloud access.

Requires Docker and Python 3. Uses unique container names, loopback-only random
ports and local test credentials. Removes only resources created by this run.
"""

import argparse
import base64
from collections import Counter
import concurrent.futures
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]


def command(*args, input_text=None, check=True, timeout=120):
    result = subprocess.run(args, input=input_text, text=True, capture_output=True,
                            cwd=ROOT, timeout=timeout, encoding="utf-8")
    if check and result.returncode:
        raise RuntimeError(f"{args[0]} failed: {result.stderr or result.stdout}")
    return (result.stdout + (result.stderr if not check else "")).strip()


def wait_for(description, predicate, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (OSError, ValueError, RuntimeError) as exc:
            last = exc
        time.sleep(0.5)
    raise RuntimeError(f"Timed out: {description}; last error: {last}")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify_load(batches, ingest_urls, query_base, health_urls, request, inspect):
    """Reconcile every series after bounded concurrent traffic and replica retries."""
    kinds = ("counter", "gauge", "histogram")
    timestamp = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=2)).isoformat()
    expected = {}
    for n in range(batches * 500):
        key = (kinds[n % 3], str(n % 200))
        value = n % 17 + 1
        row = expected.setdefault(key, dict(count=0, sum=0, min=value, max=value, last=value))
        row["count"] += 1
        row["sum"] += value
        row["min"] = min(row["min"], value)
        row["max"] = max(row["max"], value)
        # Equal timestamps use the higher value as the deterministic last.
        row["last"] = row["max"]

    samples, probe_errors = {}, []
    stopped = threading.Event()
    aborted = threading.Event()

    def probe():
        while not stopped.is_set():
            try:
                for name, base in health_urls.items():
                    require(request(base + "/healthz")[0] == 200, f"{name} liveness failed under load")
                    text = request(base + "/metrics", raw=True)[1]
                    rss = next(float(line.split()[1]) for line in text.splitlines()
                               if line.startswith("process_resident_memory_bytes "))
                    samples[name] = max(samples.get(name, 0), rss)
            except Exception as exc:
                probe_errors.append(str(exc))
            stopped.wait(1)

    monitor = threading.Thread(target=probe, daemon=True)

    def send_batch(index):
        pair_started = time.monotonic()
        points = [dict(metric="verify.pressure." + kinds[n % 3], kind=kinds[n % 3],
                       value=n % 17 + 1, timestamp=timestamp,
                       labels=dict(host=str(n % 200), region="test", detail="x" * 128))
                  for n in range(index * 500, (index + 1) * 500)]
        body = {"points": points}
        batch_id = None
        observations = []
        for replica in (index % 2, (index + 1) % 2):
            deadline = time.monotonic() + 60
            while True:
                require(not aborted.is_set(), "load stopped after a prior worker failure")
                started = time.monotonic()
                code, result, headers = request(ingest_urls[replica], body, idem=f"pressure-{index}")
                observations.append((code, time.monotonic() - started))
                if code == 202:
                    require(result["accepted"] == 500 and result["rejected"] == 0, "load batch partially accepted")
                    require(batch_id is None or result["batch_id"] == batch_id, "load retry changed identity")
                    batch_id = result["batch_id"]
                    break
                require(code in (429, 503), f"unexpected load status: {code}: {result}")
                require(time.monotonic() < deadline, "load retry deadline exceeded")
                time.sleep(min(5, max(0.1, float(headers.get("Retry-After", "1")))))
        return observations, time.monotonic() - pair_started

    def guarded_batch(index):
        try:
            require(not aborted.is_set(), "load stopped after a prior worker failure")
            return send_batch(index)
        except Exception:
            # Executor.map queues the whole run. Fail remaining work promptly
            # instead of spending a retry deadline on every queued batch.
            aborted.set()
            raise

    started = time.monotonic()
    monitor.start()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(guarded_batch, range(batches)))
        observations = [item for batch, _ in results for item in batch]
        pair_times = sorted(duration for _, duration in results)
        submitted = time.monotonic() - started

        def reconcile():
            for kind in kinds:
                for agg in ("count", "sum", "min", "max", "last"):
                    url = f"{query_base}/v1/query?from=-1h&metric=verify.pressure.{kind}&agg={agg}"
                    code, result, _ = request(url)
                    require(code == 200 and not result.get("truncated"), "load query failed or truncated")
                    actual = {}
                    for series in result["series"]:
                        require(series["kind"] == kind, "metric kind changed under load")
                        require(len(series["points"]) == 1, "fixed-timestamp load split across windows")
                        actual[series["labels"]["host"]] = series["points"][0]["v"]
                    wanted = {host: row[agg] for (typ, host), row in expected.items() if typ == kind}
                    if actual != wanted:
                        return False
            return True

        wait_for("every load series and aggregate reconciled", reconcile, timeout=120)
        elapsed = time.monotonic() - started

        # The same reads, stepped. Every load point shares one window, so a
        # bucket merged in the database must equal it exactly -- through the
        # packaged query service, under its restricted role.
        for kind in kinds:
            aggs = ("count", "sum", "min", "max", "last") + (("p50", "p99") if kind == "histogram" else ())
            for agg in aggs:
                base_url_ = f"{query_base}/v1/query?from=-1h&metric=verify.pressure.{kind}&agg={agg}"
                code, plain, _ = request(base_url_)
                require(code == 200, f"unstepped {kind} {agg} failed: {code}")
                code, stepped, _ = request(base_url_ + "&step=1h")
                require(code == 200 and stepped.get("step") == "1h" and not stepped.get("warnings"),
                        f"stepped {kind} {agg} failed: {code} {stepped}")
                values = lambda result: {s["labels"]["host"]: [p["v"] for p in s["points"]]
                                         for s in result["series"]}
                require(values(plain) == values(stepped),
                        f"stepped {kind} {agg} disagrees with the stored windows it merged")
    finally:
        stopped.set()
        monitor.join(timeout=65)
    require(not monitor.is_alive() and not probe_errors, f"load probes failed: {probe_errors}")
    require(len(samples) == len(health_urls), "memory/liveness probes did not cover every service")
    for name in health_urls:
        state = inspect(name)
        require(state["Running"] and not state["OOMKilled"] and state["RestartCount"] == 0,
                f"{name} restarted or exceeded memory under load")
    accepted = sorted(latency for code, latency in observations if code == 202)
    report = dict(points=batches * 500, series=len(expected), requests=len(observations),
                  statuses=dict(Counter(code for code, _ in observations)),
                  submit_seconds=round(submitted, 3), reconcile_seconds=round(elapsed, 3),
                  accepted_attempt_p95_ms=round(accepted[int((len(accepted) - 1) * .95)] * 1000, 2),
                  batch_pair_p95_ms=round(pair_times[int((len(pair_times) - 1) * .95)] * 1000, 2),
                  sampled_peak_rss_mib={name: round(rss / 1024**2, 2) for name, rss in samples.items()})
    print("PASS: load reconciliation " + json.dumps(report, sort_keys=True), flush=True)


def verify_dead_letters(query_base, ingest_url, broker_base, aggregator_metrics, request, sql, total):
    """Dead-letter a valid batch and a poison message for real, read them back, then replay."""
    letters_url = query_base + "/v1/dead-letters"

    def listing(key="a", suffix=""):
        code, page, _ = request(letters_url + suffix, key=key)
        require(code == 200, f"dead-letter listing failed: {code}: {page}")
        return page

    # An empty list is only evidence once the index says it is reading the queue.
    def reading():
        checked = listing()["summary"].get("checked_at")
        return bool(checked) and (dt.datetime.now(dt.timezone.utc)
                                  - dt.datetime.fromisoformat(checked.replace("Z", "+00:00"))).total_seconds() < 60
    wait_for("dead-letter index reports that it is reading the queue", reading)
    require(listing()["dead_letters"] == [] and listing("b")["dead_letters"] == [],
            "dead letters listed before anything was dead-lettered")
    require(request(letters_url, key=None)[0] == 401, "unauthenticated dead-letter listing accepted")

    def retried():
        text = request(aggregator_metrics, raw=True)[1]
        return sum(float(line.rsplit(" ", 1)[1]) for line in text.splitlines()
                   if line.startswith("fluxgate_consume_messages_total{") and 'outcome="retried"' in line)

    # Take the delivery ledger away from the aggregator. Every delivery of a
    # valid batch now fails at the ledger lookup, as it would with storage
    # unavailable, until the broker gives up and forwards it.
    stamp = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=2)).isoformat()
    body = {"points": [dict(metric="verify.deadletter", kind="counter", value=5, timestamp=stamp,
                            labels=dict(source="replay"))]}
    poison_batch = "poison-" + uuid.uuid4().hex
    before = retried()
    sql("REVOKE SELECT ON processed_batches FROM fluxgate_aggregator")
    try:
        code, accepted, _ = request(ingest_url, body, idem="dead-letter")
        require(code == 202, f"dead-letter fixture was not accepted: {code}: {accepted}")
        poison = {"messages": [{"data": base64.b64encode(b'{"schema_version":"99"}').decode(),
                                "attributes": {"tenant_id": "tenant-a", "batch_id": poison_batch,
                                               "request_id": "verify-poison", "point_count": "3"}}]}
        require(request(broker_base + "/topics/telemetry-raw:publish", poison)[0] == 200, "poison publication failed")
        wait_for("the broker exhausted its delivery attempts", lambda: retried() - before >= 5, timeout=120)
        require(total("verify.deadletter") == 0, "a batch that could not be committed is in the rollups")
    finally:
        sql("GRANT SELECT ON processed_batches TO fluxgate_aggregator")

    # The index could not write either while the ledger was unreadable. Its
    # messages stayed queued, and it catches up by itself.
    def indexed():
        found = {d["reason"]: d for d in listing()["dead_letters"]}
        return found if len(found) == 2 else None
    wait_for("both dead letters indexed", lambda: indexed() is not None, timeout=180)
    found = indexed()
    exhausted, unreadable = found["delivery_exhausted"], found["invalid_envelope"]
    require(exhausted["batch_id"] == accepted["batch_id"] and exhausted["state"] == "open"
            and exhausted["points"] == 1 and exhausted["windows"] == 1 and exhausted["windows_committed"] == 0
            and exhausted["delivery_attempts"] == 5
            and exhausted["metrics"] == [dict(metric="verify.deadletter", kind="counter", points=1)],
            f"valid dead letter misdescribed: {exhausted}")
    require(unreadable["batch_id"] == poison_batch and unreadable["request_id"] == "verify-poison"
            and unreadable["state"] == "open" and unreadable["windows"] == 0 and unreadable["points"] == 3
            and "schema version" in unreadable["detail"], f"poison dead letter misdescribed: {unreadable}")
    summary = listing()["summary"]
    require(summary["open"] == 2 and summary["resolved"] == 0 and summary["open_unreadable"] == 1,
            f"dead-letter summary wrong: {summary}")

    code, detail, _ = request(f"{letters_url}/{exhausted['id']}")
    require(code == 200 and detail["sample"][0]["value"] == 5 and detail["sample"][0]["labels"] == {"source": "replay"}
            and [w["committed"] for w in detail["window_list"]] == [False], f"dead-letter detail wrong: {code}: {detail}")
    code, detail, _ = request(f"{letters_url}/{unreadable['id']}")
    require(code == 200 and detail["raw_preview"] == '{"schema_version":"99"}' and detail["sample"] == [],
            f"poison detail wrong: {code}: {detail}")

    # Another tenant sees neither the list nor an entry it somehow knows the ID of.
    require(listing("b")["dead_letters"] == [] and listing("b")["summary"]["open"] == 0, "dead letters crossed tenants")
    require(request(f"{letters_url}/{exhausted['id']}", key="b")[0] == 404, "dead letter readable by another tenant")
    require(len(listing(suffix="?limit=1")["dead_letters"]) == 1 and listing(suffix="?limit=1").get("next_cursor"),
            "dead-letter listing did not page")
    paged = listing(suffix="?limit=1&cursor=" + listing(suffix="?limit=1")["next_cursor"])
    require(len(paged["dead_letters"]) == 1 and "next_cursor" not in paged
            and paged["dead_letters"][0]["id"] != listing(suffix="?limit=1")["dead_letters"][0]["id"],
            "dead-letter cursor repeated or skipped an entry")
    require(request(letters_url + "?state=lost")[0] == 422, "invalid dead-letter state accepted")

    # Replay as the runbook does: take the original message from the inspection
    # subscription, republish it unchanged under its own identity, acknowledge it.
    inspect_base = broker_base + "/subscriptions/telemetry-dlq-inspect"
    original = None

    def pulled():
        nonlocal original
        _, batch, _ = request(inspect_base + ":pull", {"maxMessages": 10, "returnImmediately": True})
        for received in batch.get("receivedMessages", []):
            if received["message"].get("attributes", {}).get("batch_id") == accepted["batch_id"]:
                original = received
        return original is not None
    wait_for("the original message in the inspection subscription", pulled)
    attributes = {key: value for key, value in original["message"]["attributes"].items()
                  if not key.startswith("CloudPubSubDeadLetter")}
    require(original["message"]["attributes"].get("CloudPubSubDeadLetterSourceDeliveryCount") == "5",
            "the broker did not record its delivery attempts")
    replay = {"messages": [{"data": original["message"]["data"], "attributes": attributes}]}
    require(request(broker_base + "/topics/telemetry-raw:publish", replay)[0] == 200, "replay publication failed")
    require(request(inspect_base + ":acknowledge", {"ackIds": [original["ackId"]]})[0] == 200,
            "acknowledging the replayed dead letter failed")

    wait_for("the replayed batch counted exactly once", lambda: total("verify.deadletter") == 5, timeout=120)

    def resolved():
        entry = next(d for d in listing()["dead_letters"] if d["id"] == exhausted["id"])
        return entry["state"] == "resolved" and entry["windows_committed"] == 1 and "resolved_at" in entry
    wait_for("the replayed dead letter resolved from the ledger", resolved, timeout=60)
    summary = listing()["summary"]
    require(summary["open"] == 1 and summary["resolved"] == 1 and summary["open_unreadable"] == 1,
            f"dead-letter summary wrong after replay: {summary}")
    require([d["id"] for d in listing(suffix="?state=open")["dead_letters"]] == [unreadable["id"]]
            and [d["id"] for d in listing(suffix="?state=resolved")["dead_letters"]] == [exhausted["id"]],
            "dead-letter state filter wrong after replay")
    require(total("verify.deadletter") == 5, "replay was counted more than once")
    print("PASS: a valid batch and a poison message dead-lettered by the broker, indexed under restricted roles, "
          "tenant-isolated, replayed from the inspection subscription and resolved from the ledger", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--image-prefix", default="fluxgate-validation")
    parser.add_argument("--tag", default="local")
    parser.add_argument("--load-batches", type=int, default=0,
                        help="also reconcile 500 points per batch under 16 concurrent clients (0..2000)")
    args = parser.parse_args()
    if not 0 <= args.load_batches <= 2000:
        parser.error("--load-batches must be 0..2000")
    images = {service: f"{args.image_prefix}/{service}:{args.tag}"
              for service in ("ingest-api", "aggregator", "query-api", "migrate")}
    if not args.skip_build:
        revision = command("git", "rev-parse", "HEAD")
        if command("git", "status", "--porcelain"):
            revision += "-dirty"
        for service, image in images.items():
            print(f"Building {service}", flush=True)
            command("docker", "build", "-f", "build/docker/Dockerfile", "--build-arg",
                    f"SERVICE={service}", "--build-arg", f"COMMIT={revision}", "-t", image, ".", timeout=600)

    prefix = "fluxgate-check-" + uuid.uuid4().hex[:10]
    containers = []
    command("docker", "network", "create", prefix)

    def start(suffix, image, env=None, port=None, extra=()):
        name = prefix + "-" + suffix
        containers.append(name)
        cmd = ["docker", "run", "-d", "--name", name, "--network", prefix]
        if image in images.values():
            memory = "1g" if image == images["aggregator"] else "512m"
            cmd += ["--memory", memory, "--read-only", "--cap-drop=ALL",
                    "--security-opt=no-new-privileges"]
        if port:
            cmd += ["-p", f"127.0.0.1::{port}"]
        for key, value in (env or {}).items():
            cmd += ["-e", f"{key}={value}"]
        command(*cmd, image, *extra)
        return name

    def base_url(name, port=8080):
        mapping = command("docker", "port", name, f"{port}/tcp").splitlines()[0]
        return "http://" + mapping

    secret = "isolated-pipeline-test-secret"
    keys = json.dumps([dict(key_id=key, tenant_id=tenant,
                           secret_sha256=hashlib.sha256(secret.encode()).hexdigest())
                       for key, tenant in (("a", "tenant-a"), ("b", "tenant-b"))])

    def request(url, body=None, key="a", idem=None, raw=False):
        headers = {}
        if key:
            headers["Authorization"] = f"Bearer fxg_{key}_{secret}"
        if idem:
            headers["Idempotency-Key"] = idem
        if body is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(body, separators=(",", ":")).encode()
        req = urllib.request.Request(url, data=body, headers=headers)
        try:
            response = urllib.request.urlopen(req, timeout=15)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            data = response.read().decode()
            return response.status, data if raw else json.loads(data), response.headers

    def ready(name):
        wait_for(name + " readiness", lambda: request(base_url(name) + "/readyz")[0] == 200)

    try:
        postgres = start("postgres", "postgres:17-alpine", {
            "POSTGRES_USER": "fluxgate", "POSTGRES_PASSWORD": "fluxgate", "POSTGRES_DB": "fluxgate"})
        broker = start("pubsub", "gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators", port=8085,
                       extra=("gcloud", "beta", "emulators", "pubsub", "start", "--host-port=0.0.0.0:8085", "--project=fluxgate-test"))

        def sql(statement, database="fluxgate"):
            # The image's temporary initialization server accepts Unix sockets
            # before the final TCP server is ready for the application.
            return command("docker", "exec", "-i", "-e", "PGPASSWORD=fluxgate", postgres,
                           "psql", "-h", "127.0.0.1", "-U", "fluxgate", "-d", database,
                           "-v", "ON_ERROR_STOP=1", "-tAc", statement)

        wait_for("PostgreSQL", lambda: sql("SELECT 1") == "1")
        wait_for("Pub/Sub", lambda: request(base_url(broker, 8085) + "/v1/projects/fluxgate-test/topics")[0] == 200)
        for role in ("ingest", "aggregator", "query"):
            sql(f"CREATE ROLE fluxgate_{role} LOGIN PASSWORD 'local-test-password'")
        owner_dsn = f"postgres://fluxgate:fluxgate@{postgres}/fluxgate?sslmode=disable"
        command("docker", "run", "--rm", "--network", prefix, "-e", "DATABASE_URL=" + owner_dsn,
                images["migrate"], "-grant-runtime-roles")

        def runtime_env(role, database="fluxgate"):
            return dict(ENVIRONMENT="dev", API_KEYS=keys, GCP_PROJECT_ID="fluxgate-test",
                        PUBSUB_EMULATOR_HOST=broker + ":8085", DATABASE_MIGRATE="false",
                        DATABASE_URL=f"postgres://fluxgate_{role}:local-test-password@{postgres}/{database}?sslmode=disable",
                        SHUTDOWN_GRACE_PERIOD="0s", SHUTDOWN_DRAIN_TIMEOUT="3s",
                        HTTP_MAX_CONCURRENT="8", HTTP_HANDLER_TIMEOUT="3s", HTTP_WRITE_TIMEOUT="5s", PUBSUB_PUBLISH_TIMEOUT="2s")

        aggregator_env = runtime_env("aggregator")
        aggregator_env["GOMEMLIMIT"] = "700MiB"
        aggregator_env.update(AGGREGATOR_WINDOW_SIZE="5s", AGGREGATOR_ALLOWED_LATENESS="1s",
                              AGGREGATOR_FLUSH_INTERVAL="1s", AGGREGATOR_IDLE_TIMEOUT="1s", PRUNE_INTERVAL="1s")
        aggregator = start("aggregator", images["aggregator"], aggregator_env, port=8080)
        first = start("ingest-a", images["ingest-api"], runtime_env("ingest"), port=8080)
        second = start("ingest-b", images["ingest-api"], runtime_env("ingest"), port=8080)
        reader = start("query", images["query-api"], runtime_env("query"), port=8080)
        for name in (aggregator, first, second, reader):
            ready(name)
        ingest_urls = [base_url(name) + "/v1/ingest" for name in (first, second)]
        query_url = base_url(reader) + "/v1/query?from=-1h&agg=sum&metric="
        dashboard_code, dashboard_html, dashboard_headers = request(base_url(reader) + "/dashboard/", key=None, raw=True)
        require(dashboard_code == 200 and 'id="query-form"' in dashboard_html, "query image is missing the embedded dashboard")
        require("script-src 'self'" in dashboard_headers.get("Content-Security-Policy", ""), "dashboard security policy is missing")
        for module in ("app.js", "core.js", "demo.js", "ui.js", "deadletters.js", "theme.js", "dashboard.css"):
            require(request(base_url(reader) + "/dashboard/" + module, key=None, raw=True)[0] == 200,
                    f"embedded dashboard file is missing: {module}")
        require('id="deadletters-section"' in dashboard_html and 'id="data-section"' in dashboard_html,
                "query image embeds a dashboard without the dead-letter and data views")
        require(request(query_url + "verify.load", key=None)[0] == 401, "unauthenticated query accepted")
        require(request(ingest_urls[0], {"points": []}, key=None)[0] == 401, "unauthenticated ingest accepted")
        old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=2)).isoformat()
        body = {"points": [dict(metric="verify.load", kind="counter", value=1, timestamp=old)]}

        def retry_pair(index):
            one = request(ingest_urls[index % 2], body, idem=f"load-{index}")
            two = request(ingest_urls[(index + 1) % 2], body, idem=f"load-{index}")
            require(one[0] == two[0] == 202 and one[1]["batch_id"] == two[1]["batch_id"], "cross-replica retry changed identity")
            return one[1]["batch_id"]

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            batch_ids = list(pool.map(retry_pair, range(40)))
        require(len(set(batch_ids)) == 40, "distinct requests shared batch identities")
        command("docker", "restart", "-t", "5", first)
        ready(first)
        # Docker can choose a new ephemeral host port after restart.
        ingest_urls[0] = base_url(first) + "/v1/ingest"
        replay = request(ingest_urls[0], body, idem="load-0")
        require(replay[0] == 202 and replay[1]["batch_id"] == batch_ids[0], "restart lost durable retry record")
        different = {"points": [dict(metric="verify.load", kind="counter", value=99, timestamp=old)]}
        require(request(ingest_urls[1], different, idem="load-0")[0] == 409, "conflicting retry accepted")

        def total(metric, key="a"):
            code, result, _ = request(query_url + metric, key=key)
            require(code == 200, "query failed")
            return sum(point["v"] for series in result["series"] for point in series["points"])

        wait_for("40 unique points counted once", lambda: total("verify.load") == 40)
        require(total("verify.load", "b") == 0, "tenant isolation failed")
        print("PASS: auth, 40 concurrent requests, cross-replica/restart retries, exact totals and tenant isolation", flush=True)

        verify_dead_letters(base_url(reader), ingest_urls[0], base_url(broker, 8085) + "/v1/projects/fluxgate-test",
                            base_url(aggregator) + "/metrics", request, sql, total)

        if args.load_batches:
            def inspect(name):
                info = json.loads(command("docker", "inspect", name))[0]
                return dict(info["State"], RestartCount=info["RestartCount"])
            verify_load(args.load_batches, ingest_urls, base_url(reader),
                        {name: base_url(name) for name in (first, second, aggregator, reader)}, request, inspect)

        # Block rollup writes in the disposable database so a periodic/pressure
        # checkpoint cannot win the race against the deliberate process kill.
        command("docker", "exec", "-d", "-e", "PGPASSWORD=fluxgate", "-e", "PGAPPNAME=fluxgate-crash-gate",
                postgres, "psql", "-h", "127.0.0.1", "-U", "fluxgate", "-d", "fluxgate", "-v", "ON_ERROR_STOP=1",
                "-c", "BEGIN; LOCK TABLE rollups IN EXCLUSIVE MODE; SELECT pg_sleep(120); ROLLBACK;")
        wait_for("crash fixture holds rollup write lock", lambda: sql("SELECT count(*) FROM pg_locks l "
                 "JOIN pg_stat_activity a ON a.pid=l.pid WHERE a.application_name='fluxgate-crash-gate' "
                 "AND l.relation='rollups'::regclass AND l.mode='ExclusiveLock' AND l.granted") == "1")
        metric_url = base_url(aggregator) + "/metrics"
        def consumed():
            metrics = request(metric_url, raw=True)[1]
            return sum(float(line.rsplit(" ", 1)[1]) for line in metrics.splitlines()
                       if line.startswith("fluxgate_consume_messages_total{") and 'outcome="ok"' in line)
        before = consumed()
        future = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=2)
        crash_body = {"points": [dict(metric="verify.crash", kind="gauge", value=7, timestamp=future.isoformat())]}
        require(request(ingest_urls[0], crash_body, idem="crash")[0] == 202, "crash test publish failed")
        wait_for("aggregator accepted uncommitted message", lambda: consumed() > before)
        require(sql("SELECT count(*) FROM rollups WHERE metric='verify.crash'") == "0", "crash fixture flushed early")
        command("docker", "kill", "--signal=KILL", aggregator)
        sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='fluxgate-crash-gate'")
        command("docker", "start", aggregator)
        ready(aggregator)
        marker = {"points": [dict(metric="verify.marker", kind="gauge", value=0,
                                   timestamp=(future + dt.timedelta(minutes=1)).isoformat())]}
        require(request(ingest_urls[0], marker)[0] == 202, "watermark marker failed")
        wait_for("redelivery after hard termination", lambda: sql("SELECT COALESCE(sum(sum),0) FROM rollups WHERE metric='verify.crash'") == "7", timeout=120)
        require(total("verify.load") == 40, "recovery double-counted earlier data")
        print("PASS: forced aggregator termination before commit and broker redelivery", flush=True)

        command("docker", "stop", "-t", "5", postgres)
        failed = request(ingest_urls[0], body, idem="database-outage")
        require(failed[0] == 503, "database outage was acknowledged as accepted")
        command("docker", "start", postgres)
        wait_for("database recovery", lambda: sql("SELECT 1") == "1")
        ready(first)
        require(request(ingest_urls[1], body, idem="database-outage")[0] == 202, "retry after DB recovery failed")
        wait_for("recovered write counted once", lambda: total("verify.load") == 41)

        # More than one cleanup chunk, exercised by the actual restricted role.
        sql("INSERT INTO ingest_requests (tenant_id,idempotency_key,fingerprint,status,response,batch,expires_at) "
            "SELECT 'expired','key-'||i,'fp',202,'{}'::bytea,'{}'::jsonb,now()-interval '1 hour' FROM generate_series(1,10050) i")
        wait_for("retention drains multiple chunks", lambda: sql("SELECT count(*) FROM ingest_requests WHERE tenant_id='expired'") == "0")

        # Expired windows become hours, merged by the aggregator's restricted
        # role: 120 one-minute windows forty days old must leave rollups and
        # arrive as two archived hours holding every observation.
        aged = "date_trunc('hour', now()) - interval '40 days'"
        sql("INSERT INTO rollups (tenant_id,metric,kind,label_hash,labels,window_start,window_end,"
            "count,sum,min,max,last,last_event_at) "
            f"SELECT 'archive-check','verify.archive','gauge','h','{{}}'::jsonb,{aged} + i * interval '1 minute',"
            f"{aged} + (i + 1) * interval '1 minute',1,i,i,i,i,{aged} + i * interval '1 minute' "
            "FROM generate_series(0, 119) i")
        wait_for("expired windows compacted into archived hours", lambda:
                 sql("SELECT count(*) FROM rollups WHERE tenant_id='archive-check'") == "0" and
                 sql("SELECT count(*) || '/' || sum(count) || '/' || sum(sum) || '/' || max(max) "
                     "FROM rollups_archive WHERE tenant_id='archive-check'") == "2/120/7140/119")
        print("PASS: database outage/recovery, retention and archive compaction under restricted runtime permissions", flush=True)

        # Quiesce writers so exact table fingerprints can be compared across a
        # logical backup. Cloud SQL PITR and infrastructure recovery remain
        # separate staging exercises; this proves the application's restore path.
        command("docker", "stop", "-t", "10", first, second, aggregator, reader)
        tables = ("rollups", "rollups_archive", "processed_batches", "ingest_requests",
                  "tenant_revisions", "tenant_quota_buckets", "dead_letters",
                  "dead_letter_index_status", "schema_migrations")

        def fingerprint(table, database="fluxgate"):
            return sql("SELECT md5(COALESCE(string_agg(to_jsonb(t)::text,'' "
                       f"ORDER BY to_jsonb(t)::text),'')) FROM {table} t", database)

        snapshots = {table: fingerprint(table) for table in tables}
        restore_started = time.monotonic()
        command("docker", "exec", "-e", "PGPASSWORD=fluxgate", postgres,
                "pg_dump", "-h", "127.0.0.1", "-U", "fluxgate", "-d", "fluxgate",
                "--format=custom", "--file=/tmp/fluxgate-backup.dump")
        sql("CREATE DATABASE fluxgate_restored")
        command("docker", "exec", "-e", "PGPASSWORD=fluxgate", postgres,
                "pg_restore", "-h", "127.0.0.1", "-U", "fluxgate", "-d", "fluxgate_restored",
                "--no-owner", "--no-acl", "--exit-on-error", "--single-transaction", "/tmp/fluxgate-backup.dump")
        for table in tables:
            require(fingerprint(table, "fluxgate_restored") == snapshots[table], f"restore changed {table}")
        restore_dsn = f"postgres://fluxgate:fluxgate@{postgres}/fluxgate_restored?sslmode=disable"
        command("docker", "run", "--rm", "--network", prefix, "-e", "DATABASE_URL=" + restore_dsn,
                images["migrate"], "-grant-runtime-roles")
        restored_query = start("restored-query", images["query-api"], runtime_env("query", "fluxgate_restored"), port=8080)
        restored_ingest = start("restored-ingest", images["ingest-api"], runtime_env("ingest", "fluxgate_restored"), port=8080)
        restored_agg_env = dict(aggregator_env, LOG_LEVEL="debug",
                               DATABASE_URL=runtime_env("aggregator", "fluxgate_restored")["DATABASE_URL"])
        restored_aggregator = start("restored-aggregator", images["aggregator"], restored_agg_env, port=8080)
        for name in (restored_query, restored_ingest, restored_aggregator):
            ready(name)
        restored_url = base_url(restored_ingest) + "/v1/ingest"
        query_url = base_url(restored_query) + "/v1/query?from=-1h&agg=sum&metric="
        require(total("verify.load") == 41 and total("verify.load", "b") == 0, "restored query/isolation failed")
        replay = request(restored_url, body, idem="load-0")
        require(replay[0] == 202 and replay[1]["batch_id"] == batch_ids[0], "restore lost retry identity")
        require(request(restored_url, different, idem="load-0")[0] == 409, "restore lost payload conflict protection")

        # Republish a known original delivery directly to the local emulator.
        # Seeing its specific duplicate log proves the restored ledger, not just
        # the HTTP replay cache, suppressed it before checking the total again.
        envelope = dict(schema_version="1", batch_id=batch_ids[0], tenant_id="tenant-a",
                        received_at=old, points=body["points"])
        publish = {"messages": [{"data": base64.b64encode(json.dumps(envelope).encode()).decode(),
                                 "attributes": {"schema_version": "1", "tenant_id": "tenant-a",
                                                "batch_id": batch_ids[0]}}]}
        broker_url = base_url(broker, 8085) + "/v1/projects/fluxgate-test/topics/telemetry-raw:publish"
        require(request(broker_url, publish)[0] == 200, "restored replay publication failed")
        wait_for("restored ledger suppresses broker redelivery",
                 lambda: any("skipping duplicate batch" in line and batch_ids[0] in line
                             for line in command("docker", "logs", restored_aggregator, check=False).splitlines()))
        require(total("verify.load") == 41, "restored ledger double-counted broker replay")
        require(request(restored_url, body, idem="post-restore")[0] == 202, "restored pipeline rejected fresh write")
        wait_for("fresh write through restored pipeline", lambda: total("verify.load") == 42)
        print(f"PASS: backup/restore, exact table fingerprints, restricted roles, retry identities, "
              f"broker duplicate suppression and fresh writes ({time.monotonic() - restore_started:.2f}s)", flush=True)
        print("Pipeline verification passed. No GCP resources were used.", flush=True)
    except BaseException:
        for name in containers:
            print(f"--- {name} ---\n" + command("docker", "logs", "--tail", "30", name, check=False), flush=True)
        raise
    finally:
        for name in reversed(containers):
            command("docker", "rm", "-f", "-v", name, check=False)
        command("docker", "network", "rm", prefix, check=False)


if __name__ == "__main__":
    main()
