#!/usr/bin/env python3
"""Supervise an isolated candidate broker and mixed-load verifier; never publish."""
import argparse
from collections import deque
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import statistics
import subprocess
import sys
import threading
import time
import uuid

MIB = 1024 * 1024
GIB = 1024 * MIB
RUN_ID_LABEL = "mqlite.acceptance.run_id"
ROLE_LABEL = "mqlite.acceptance.role"
HELPER_KIND_LABEL = "mqlite.acceptance.helper_kind"


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def save(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")
    temporary.replace(path)


def tree_size(path):
    def walk_error(error):
        if not isinstance(error, FileNotFoundError):
            raise error

    total = 0
    for root, _, files in os.walk(path, onerror=walk_error):
        for name in files:
            try:
                info = os.stat(Path(root) / name)
            except FileNotFoundError:
                # Pending batches disappear and JSON files are replaced atomically.
                continue
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
    return total


def file_hash(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(MIB), b""):
            h.update(block)
    return h.hexdigest()


class Logs:
    """Continuously consume Docker logs so rotation cannot erase an error verdict."""
    def __init__(self, docker, name, output):
        self.lines = 0
        self.errors = 0
        self.samples = []
        self.digest = hashlib.sha256()
        self.failure = None
        self.lock = threading.Lock()
        self.output = output
        self.proc = subprocess.Popen([docker, "logs", "--follow", "--timestamps", name],
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.thread = threading.Thread(target=self.read, daemon=True)
        self.thread.start()

    def read(self):
        try:
            for raw in iter(lambda: self.proc.stdout.readline(MIB + 1), b""):
                require(len(raw) <= MIB, "unexpected oversized log line")
                line = raw.decode("utf-8", errors="replace")
                with self.lock:
                    self.lines += 1
                    self.digest.update(raw)
                    if re.search(r'\b(?:ERRO|ERROR|FATAL|PANIC)\b|level=error\b|"level"\s*:\s*"error"|panic:|fatal error:',
                                 line, re.IGNORECASE):
                        self.errors += 1
                        if len(self.samples) < 20:
                            self.samples.append(line.rstrip())
                        save(self.output, self.report_unlocked())
        except BaseException as exc:
            self.failure = str(exc)
        finally:
            self.proc.stdout.close()

    def report_unlocked(self):
        return {"lines": self.lines, "errors": self.errors, "first_errors": self.samples,
                "sha256": self.digest.hexdigest(), "reader_failure": self.failure,
                "reader_exit_code": self.proc.poll()}

    def report(self):
        with self.lock:
            return self.report_unlocked()

    def finish(self):
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        self.thread.join(timeout=10)
        require(not self.thread.is_alive(), "log monitor did not stop")
        save(self.output, self.report())


def verify_runner(out, expected_status, duration_seconds, provenance, supervised_seconds):
    """Bind the completed workload verdict and its configuration to this run."""
    result_path = out / "runner" / "result.json"
    require(result_path.is_file(), "runner exited without a result")
    runner = json.loads(result_path.read_text())
    require(runner.get("status") == expected_status, "runner verdict does not match requested duration")
    require(runner.get("production_ready") is (expected_status == "PASS"), "runner production flag mismatch")
    require(runner.get("requested_seconds") == duration_seconds
            and runner.get("validated_activity_seconds") == duration_seconds,
            "runner requested duration or validated activity mismatch")
    elapsed = runner.get("elapsed_seconds")
    require(isinstance(elapsed, (int, float)) and duration_seconds <= elapsed <= supervised_seconds,
            "runner elapsed time is outside supervised workload interval")
    details = json.loads((out / "runner" / "metadata.json").read_text())
    require(details.get("provenance") == provenance
            and json.loads((out / "provenance.json").read_text()) == provenance,
            "runner provenance differs from this candidate run")
    config = details.get("config", {})
    require(config.get("duration_ns") == duration_seconds * 1_000_000_000
            and config.get("endpoint") == "http://broker:6754"
            and config.get("outbox_db") == "/data/outbox.db"
            and config.get("evidence") == "/evidence/runner"
            and config.get("token_env") == "MQLITE_TOKEN", "runner workload configuration mismatch")
    return runner


def parse_cgroup_memory_sample(raw, expected_cid, expected_memory_max):
    """Parse target container cgroup v2 memory.stat, PID-1/CID/limit binding, and VM df."""
    require(bool(re.fullmatch(r"[0-9a-f]{64}", expected_cid)), "invalid expected broker container ID")
    require(isinstance(expected_memory_max, int) and expected_memory_max > 0, "invalid expected memory.max")
    sections = {}
    current = None
    for line in raw.splitlines():
        if line.startswith("===") and line.endswith("===") and len(line) > 6:
            current = line[3:-3]
            sections[current] = []
        elif current is not None:
            sections[current].append(line)
    for key in ("DIR", "PROCS", "MAX", "MEM", "DF"):
        require(key in sections and sections[key], "missing cgroup sample section: " + key)
    cgroup_dir = sections["DIR"][0].strip()
    require(expected_cid in cgroup_dir, "sampled cgroup directory does not match broker container ID")
    pids = {ln.strip() for ln in sections["PROCS"] if ln.strip()}
    require("1" in pids, "broker PID 1 not found in sampled cgroup.procs")
    mem_max = int(sections["MAX"][0].strip())
    require(mem_max == expected_memory_max, "sampled cgroup memory.max does not match broker limit")
    memory = {}
    for ln in sections["MEM"]:
        parts = ln.split()
        if len(parts) == 2:
            memory[parts[0]] = int(parts[1])
    require("anon" in memory and "file" in memory and memory["anon"] >= 0 and memory["file"] >= 0,
            "missing anon/file counters in broker cgroup memory.stat")
    df_lines = [ln for ln in sections["DF"] if ln.strip()]
    require(len(df_lines) >= 2, "incomplete df output for VM filesystem")
    free_kib = int(df_lines[-1].split()[3])
    require(free_kib >= 0, "negative VM free space sample")
    return {"anonymous_bytes": memory["anon"], "file_cache_bytes": memory["file"],
            "vm_free_bytes": free_kib * 1024, "cgroup_dir": cgroup_dir}


def execute(args, out):
    def docker(*parts, timeout=45, required=True, env=None):
        result = subprocess.run([args.docker, *map(str, parts)], text=True,
                                capture_output=True, timeout=timeout, env=env)
        if required:
            require(result.returncode == 0, "docker " + parts[0] + ": " + result.stderr.strip())
        return result

    repo = Path(__file__).resolve().parents[2]
    source_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    dirty = subprocess.check_output(["git", "status", "--porcelain"], cwd=repo, text=True).strip()
    require(source_sha == args.expected_revision, "source HEAD differs from expected revision")
    require(not dirty or (args.allow_dirty and args.duration_seconds < 86400),
            "production acceptance requires a clean source; --allow-dirty is smoke-only")
    require(shutil.disk_usage(out).free >= 10 * GIB, "host free disk below 10 GiB before startup")
    images = {}
    for role, image in (("broker", args.broker_image), ("runner", args.runner_image)):
        info = json.loads(docker("image", "inspect", image).stdout)[0]
        labels = info.get("Config", {}).get("Labels") or {}
        require(info.get("Os") == "linux" and info.get("Architecture") == "amd64",
                role + " image must be linux/amd64")
        for key, value in (("revision", args.expected_revision), ("version", args.expected_version),
                           ("source", "https://github.com/mqlitehq/mqlite")):
            require(labels.get("org.opencontainers.image." + key) == value,
                    role + " image label mismatch: " + key)
        images[role] = {"reference": image, "id": info["Id"], "labels": labels,
                        "repo_digests": info.get("RepoDigests", [])}

    run_id = "mqlite-acceptance-" + uuid.uuid4().hex[:12]
    names = {"broker": run_id + "-broker", "runner": run_id + "-runner"}
    helper_prefix = run_id + "-helper-"
    metadata = {
        "run_id": run_id, "source_sha": source_sha, "source_dirty": dirty,
        "version": args.expected_version, "images": images, "containers": names, "network": run_id,
        "helper_namespace": {
            "prefix": helper_prefix,
            "run_id_label": RUN_ID_LABEL + "=" + run_id,
            "role_label": ROLE_LABEL + "=helper",
        },
        "duration_seconds": args.duration_seconds, "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "supervisor_pid": os.getpid(), "supervisor_sha256": file_hash(Path(__file__)),
        "budgets": {"memory_bytes_each": 512 * MIB, "cpus_each": 1,
                    "db_wal_bytes_each": 512 * MIB, "run_artifacts_bytes": 2 * GIB,
                    "host_free_bytes_min": 10 * GIB, "vm_free_bytes_min": 2 * GIB,
                    "sample_gap_seconds_max": 120, "anonymous_growth_after_warmup_bytes": 128 * MIB,
                    "warmup_seconds": 1800, "log_bytes_each": 20_000_000},
        "durability": "FULL", "phase": "starting",
    }
    save(out / "metadata.json", metadata)
    (out / "broker-data").mkdir()
    (out / "outbox-data").mkdir()
    network_created, started, monitors = False, [], {}
    active_helpers, helper_seq = set(), 0
    token = "mqk_" + uuid.uuid4().hex
    monitor_token = "mqk_" + uuid.uuid4().hex
    env = dict(os.environ, MQLITE_TOKENS=token, MQLITE_TOKEN=token,
               MQLITE_MONITOR_TOKENS=monitor_token)
    begin = time.monotonic()
    previous = begin
    max_gap = 0
    warmup = {name: deque(maxlen=20) for name in names}
    baseline, peaks = {}, {}
    report = None

    def inspect(role):
        raw = json.loads(docker("inspect", names[role]).stdout)[0]
        state = raw["State"]
        # Keep only non-secret runtime state, never Config.Env.
        return {"id": raw["Id"], "state": state, "restart_count": raw["RestartCount"]}

    def run_helper(kind, *run_args, timeout=45, required=True, env=None):
        nonlocal helper_seq
        helper_seq += 1
        name = f"{helper_prefix}{kind}-{helper_seq}"
        # Register the deterministic name before invoking docker run so even a
        # client timeout after container creation leaves an attributable handle.
        active_helpers.add(name)
        result = docker("run", "--rm", "--name", name,
                        "--label", RUN_ID_LABEL + "=" + run_id,
                        "--label", ROLE_LABEL + "=helper",
                        "--label", HELPER_KIND_LABEL + "=" + kind,
                        *run_args, timeout=timeout, required=required, env=env)
        active_helpers.discard(name)
        return result

    def list_owned_helpers():
        out_names = docker("ps", "-a", "--no-trunc",
                           "--filter", "label=" + RUN_ID_LABEL + "=" + run_id,
                           "--filter", "label=" + ROLE_LABEL + "=helper",
                           "--format", "{{.Names}}", timeout=15).stdout
        return [ln.strip() for ln in out_names.splitlines() if ln.strip()]

    def inspect_helper(name):
        res = docker("inspect", name, timeout=15, required=False)
        if res.returncode != 0:
            stderr = (res.stderr or "").strip()
            if "No such object" in stderr or "No such container" in stderr or not stderr:
                return None
            raise RuntimeError("docker inspect " + name + ": " + stderr)
        parsed = json.loads(res.stdout)
        return parsed[0] if parsed else None

    def is_owned_helper_info(info, expected_name):
        labels = (info.get("Config") or {}).get("Labels") or {}
        actual_name = (info.get("Name") or "").lstrip("/")
        return (actual_name == expected_name
                and actual_name.startswith(helper_prefix)
                and info.get("Image") == images["runner"]["id"]
                and labels.get(RUN_ID_LABEL) == run_id
                and labels.get(ROLE_LABEL) == "helper")

    def cleanup_helpers():
        errors = []
        cleaned = []
        candidates = set(active_helpers)
        try:
            candidates.update(list_owned_helpers())
        except Exception as exc:
            errors.append("helper inventory failed: " + str(exc))
        for name in sorted(candidates):
            if not name.startswith(helper_prefix):
                errors.append("unexpected non-owned helper candidate: " + name)
                continue
            try:
                info = inspect_helper(name)
                if info is None:
                    active_helpers.discard(name)
                    continue
                if not is_owned_helper_info(info, name):
                    errors.append("helper ownership mismatch: " + name)
                    continue
                cid = info["Id"]
                if (info.get("State") or {}).get("Running"):
                    stopped = docker("stop", "--time", "5", cid, timeout=15, required=False)
                    if stopped.returncode != 0:
                        docker("kill", cid, timeout=15, required=False)
                # Remove non-running helper if --rm did not already reap it.
                docker("rm", "--force", "--volumes", cid, timeout=15, required=False)
                after = inspect_helper(name)
                if after is not None and (after.get("State") or {}).get("Running"):
                    errors.append("owned helper still running after cleanup: " + name)
                else:
                    active_helpers.discard(name)
                    cleaned.append(name)
            except Exception as exc:
                errors.append("helper cleanup " + name + ": " + str(exc))
        remaining_running = []
        verification_ok = False
        try:
            still_present = list_owned_helpers()
            for name in sorted(set(still_present) | set(active_helpers)):
                info = inspect_helper(name)
                if info is not None and (info.get("State") or {}).get("Running"):
                    remaining_running.append(name)
            verification_ok = True
        except Exception as exc:
            errors.append("helper post-cleanup verification failed: " + str(exc))
        if remaining_running:
            errors.append("owned helpers still running: " + ", ".join(remaining_running))
        verified = verification_ok and not remaining_running and not errors
        return {"verified": verified, "helpers_launched": helper_seq,
                "cleaned": cleaned, "remaining_running": remaining_running, "errors": errors}

    def collect(role):
        data = out / ("broker-data" if role == "broker" else "outbox-data")
        size = tree_size(data)
        if role == "broker":
            # Broker uses minimal FROM scratch (no cat/df/sh). Sample its exact cgroup
            # from an unprivileged read-only helper sharing only the broker's PID namespace
            # (--pid=container:<broker>), binding CID, PID 1 in cgroup.procs, and 512 MiB memory.max.
            info = inspect("broker")
            cid = info["id"]
            require(info["state"].get("Running") and re.fullmatch(r"[0-9a-f]{64}", cid),
                    "broker is not running with a verifiable container ID")
            script = (
                'set -eu; '
                'found=""; count=0; '
                'for d in $(find /sys/fs/cgroup -maxdepth 5 -type d -name "*$TARGET_CID*" 2>/dev/null); do '
                '  if [ -f "$d/memory.stat" ] && [ -f "$d/cgroup.procs" ] && [ -f "$d/memory.max" ]; then '
                '    found="$d"; count=$((count + 1)); '
                '  fi; '
                'done; '
                '[ "$count" -eq 1 ] || { echo "cgroup_count=$count" >&2; exit 1; }; '
                'dir="$found"; '
                'echo "===DIR==="; printf "%s\\n" "$dir"; '
                'echo "===PROCS==="; cat "$dir/cgroup.procs"; '
                'echo "===MAX==="; cat "$dir/memory.max"; '
                'echo "===MEM==="; cat "$dir/memory.stat"; '
                'echo "===DF==="; df -Pk /'
            )
            raw = run_helper("cgroup", "--platform", "linux/amd64", "--pull", "never",
                             "--cgroupns=host", "--pid", "container:" + names["broker"],
                             "--network", "none", "--read-only",
                             "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
                             "--entrypoint", "sh", "--env", "TARGET_CID=" + cid,
                             images["runner"]["id"], "-c", script).stdout
            parsed = parse_cgroup_memory_sample(raw, cid, 512 * MIB)
            return {"anonymous_bytes": parsed["anonymous_bytes"],
                    "file_cache_bytes": parsed["file_cache_bytes"],
                    "data_directory_bytes": size, "vm_free_bytes": parsed["vm_free_bytes"]}
        mem = docker("exec", names[role], "cat", "/sys/fs/cgroup/memory.stat").stdout
        memory = {key: int(value) for key, value in (ln.split() for ln in mem.splitlines())}
        free = int(docker("exec", names[role], "df", "-Pk", "/").stdout.splitlines()[-1].split()[3]) * 1024
        return {"anonymous_bytes": memory["anon"], "file_cache_bytes": memory["file"],
                "data_directory_bytes": size, "vm_free_bytes": free}

    try:
        docker("network", "create", "--internal", run_id)
        network_created = True
        limits = ["--detach", "--platform", "linux/amd64", "--pull", "never", "--init",
                  "--user", str(os.getuid()) + ":" + str(os.getgid()),
                  "--memory=512m", "--memory-swap=512m", "--cpus=1", "--pids-limit=128",
                  "--log-opt", "max-size=10m", "--log-opt", "max-file=2",
                  "--network", run_id]
        # Register the unique name before a Docker RPC can time out after creation.
        started.append("broker")
        docker("run", *limits, "--name", names["broker"], "--network-alias", "broker",
               "--label", RUN_ID_LABEL + "=" + run_id,
               "--label", ROLE_LABEL + "=broker",
               "--mount", "type=bind,src=" + str(out / "broker-data") + ",dst=/data",
               "--env", "MQLITE_TOKENS", "--env", "MQLITE_MONITOR_TOKENS",
               "--env", "MQLITE_METRICS=on", "--env", "MQLITE_SYNC=FULL",
               images["broker"]["id"], env=env)
        monitors["broker"] = Logs(args.docker, names["broker"], out / "broker-log-summary.json")
        def status():
            response = docker("exec", "--env", "MQLITE_ENDPOINT=http://127.0.0.1:6754",
                              "--env", "MQLITE_TOKEN", names["broker"], "mqlite", "status",
                              "--output", "json", env=env, required=False)
            return json.loads(response.stdout) if response.returncode == 0 else {}

        def scrape_metrics():
            # Broker is minimal FROM scratch; scrape over the isolated internal Docker
            # network using an unprivileged read-only helper from the verified runner image.
            metrics = run_helper("metrics", "--platform", "linux/amd64", "--pull", "never",
                                 "--network", run_id, "--read-only",
                                 "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
                                 "--entrypoint", "sh", "--env", "MQLITE_TOKEN",
                                 images["runner"]["id"], "-c",
                                 'wget -q -O - --header "Authorization: Bearer $MQLITE_TOKEN" '
                                 'http://broker:6754/metrics',
                                 env=dict(env, MQLITE_TOKEN=monitor_token)).stdout
            require("mqlite_rpc_duration_seconds_bucket" in metrics, "RPC histogram scrape missing")
            return metrics

        def wait_for_metrics():
            deadline = time.monotonic() + 45
            while True:
                try:
                    return scrape_metrics()
                except RuntimeError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.25)

        def metrics_require_authentication():
            # Enabling metrics on the API listener must never enable anonymous
            # scrapes. Test both missing and invalid credentials before load starts.
            for auth in ("", "invalid-" + monitor_token):
                result = run_helper("metrics-auth", "--platform", "linux/amd64", "--pull", "never",
                                    "--network", run_id, "--read-only",
                                    "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
                                    "--entrypoint", "sh", "--env", "MQLITE_TOKEN",
                                    images["runner"]["id"], "-c",
                                    'wget -S -O /dev/null --header "Authorization: Bearer $MQLITE_TOKEN" '
                                    'http://broker:6754/metrics 2>&1 | grep -q " 401 "',
                                    env=dict(env, MQLITE_TOKEN=auth), required=False)
                require(result.returncode == 0, "metrics accepted missing or invalid credentials")

        deadline = time.monotonic() + 45
        while True:
            try:
                state = status()
                if state.get("ping_ms", -1) >= 0:
                    break
            except (OSError, json.JSONDecodeError):
                pass
            require(time.monotonic() < deadline, "authenticated storage readiness timed out")
            time.sleep(0.25)
        require(state.get("version") == args.expected_version and state.get("schema_version") == "7"
                and state.get("backend") == "local file" and state.get("auth") is True,
                "unexpected broker version/schema/storage/auth")
        metrics_require_authentication()
        # Verify authenticated scraping before starting the long-running workload;
        # otherwise a later scrape failure could be mistaken for a workload failure.
        wait_for_metrics()
        metadata["status_at_start"] = state
        broker_bin = out / ".broker-mqlite.tmp"
        try:
            docker("cp", names["broker"] + ":/usr/local/bin/mqlite", str(broker_bin))
            metadata["broker_binary_sha256"] = file_hash(broker_bin)
        finally:
            if broker_bin.exists():
                broker_bin.unlink()
        metadata["runner_binary_sha256"] = run_helper("runner-sha", "--platform", "linux/amd64", "--pull", "never",
                                                      "--network", "none", "--entrypoint", "sha256sum",
                                                      images["runner"]["id"], "/usr/local/bin/soak").stdout.split()[0]
        metadata["phase"] = "running"
        save(out / "provenance.json", metadata)
        started.append("runner")
        runner_started = time.monotonic()
        docker("run", *limits, "--name", names["runner"],
               "--label", RUN_ID_LABEL + "=" + run_id,
               "--label", ROLE_LABEL + "=runner",
               "--mount", "type=bind,src=" + str(out / "outbox-data") + ",dst=/data",
               "--mount", "type=bind,src=" + str(out) + ",dst=/evidence",
               "--env", "MQLITE_TOKEN", images["runner"]["id"],
               "--endpoint", "http://broker:6754", "--token-env", "MQLITE_TOKEN",
               "--outbox-db", "/data/outbox.db", "--evidence", "/evidence/runner",
               "--duration", str(args.duration_seconds) + "s",
               "--provenance", "/evidence/provenance.json", env=env)
        monitors["runner"] = Logs(args.docker, names["runner"], out / "runner-log-summary.json")
        save(out / "metadata.json", metadata)
        previous = time.monotonic()
        last_metrics = -60.0
        with (out / "resources.jsonl").open("w", buffering=1) as samples, \
                (out / "prometheus.jsonl").open("w", buffering=1) as histograms:
            while True:
                now = time.monotonic()
                gap = now - previous
                previous = now
                max_gap = max(max_gap, gap)
                require(gap <= 120, "supervisor sampling gap exceeded 120 seconds")
                elapsed = now - begin
                states = {role: inspect(role) for role in names}
                for role, value in states.items():
                    require(not value["state"]["OOMKilled"] and value["restart_count"] == 0,
                            role + " OOM/restart")
                    logs = monitors[role].report()
                    require(logs["errors"] == 0 and logs["reader_failure"] is None,
                            role + " unexpected error log; see log summary")
                    if value["state"]["Running"] and (
                            monitors[role].proc.poll() is not None or not monitors[role].thread.is_alive()):
                        # A normally finishing runner may exit after the first
                        # inspect but before its log stream reaches EOF.
                        value = states[role] = inspect(role)
                    require(not (value["state"]["Running"] and
                                 (monitors[role].proc.poll() is not None or not monitors[role].thread.is_alive())),
                            role + " continuous log reader stopped unexpectedly")
                require(states["broker"]["state"]["Running"], "broker exited during run")
                if not states["runner"]["state"]["Running"]:
                    require(states["runner"]["state"]["ExitCode"] == 0, "runner exited nonzero")
                    # The runner cannot exec after exit. The broker shares the
                    # same VM filesystem and is still running at this boundary.
                    require(collect("broker")["vm_free_bytes"] >= 2 * GIB, "final VM free-space budget")
                    (out / "prometheus-final.txt").write_text(scrape_metrics())
                    break
                metrics = {}
                for role in names:
                    try:
                        metrics[role] = collect(role)
                    except RuntimeError as exc:
                        # docker exec can race with a successful workload exit.
                        # Re-enter the terminal branch, which checks its exit,
                        # OOM, result and final storage, without requiring exec.
                        if role != "runner" or not str(exc).startswith("docker exec:"):
                            raise
                        value = inspect(role)
                        if value["state"]["Running"]:
                            raise
                        break
                if len(metrics) != len(names):
                    continue
                for role, metric in metrics.items():
                    anon = metric["anonymous_bytes"]
                    peaks[role] = max(peaks.get(role, 0), anon)
                    require(metric["data_directory_bytes"] <= 512 * MIB, role + " DB/WAL budget exceeded")
                    require(metric["vm_free_bytes"] >= 2 * GIB, "VM filesystem free space below 2 GiB")
                    if elapsed < 1800:
                        warmup[role].append(anon)
                    else:
                        if role not in baseline:
                            require(bool(warmup[role]), "warmup samples missing")
                            baseline[role] = statistics.median(warmup[role])
                        require(anon <= baseline[role] + 128 * MIB,
                                role + " anonymous memory grew >128 MiB after warmup")
                free = shutil.disk_usage(out).free
                size = tree_size(out)
                require(free >= 10 * GIB and size <= 2 * GIB, "host free space or evidence budget exceeded")
                sample = {"elapsed_seconds": elapsed, "time_unix": time.time(), "roles": metrics,
                          "host_free_bytes": free, "run_bytes": size,
                          "logs": {role: monitor.report() for role, monitor in monitors.items()}}
                samples.write(json.dumps(sample, sort_keys=True) + "\n")
                if elapsed - last_metrics >= 60:
                    histograms.write(json.dumps({"elapsed_seconds": elapsed, "time_unix": time.time(),
                                                 "metrics": scrape_metrics()}, sort_keys=True) + "\n")
                    last_metrics = elapsed
                save(out / "status.json", {"status": "RUNNING", "sample": sample,
                                         "containers": names, "max_sample_gap_seconds": max_gap})
                require(elapsed <= args.duration_seconds + 180, "runner exceeded bounded final drain deadline")
                time.sleep(10)
        expected_status = "PASS" if args.duration_seconds >= 86400 else "SMOKE"
        runner = verify_runner(out, expected_status, args.duration_seconds,
                               metadata, time.monotonic() - runner_started)
        report = {"status": expected_status, "production_ready": expected_status == "PASS",
                  "elapsed_seconds": time.monotonic() - begin, "runner": runner,
                  "anonymous_peak_bytes": peaks, "warmup_baseline_bytes": baseline,
                  "max_sample_gap_seconds": max_gap, "source_sha": source_sha, "images": images}
    finally:
        # Stop only this run's containers. Keep them and all data for inspection;
        # removal is an explicit later cleanup, not part of the acceptance verdict.
        primary_error = sys.exc_info()[1]
        cleanup_errors = []
        metadata["active_helpers_at_stop"] = sorted(active_helpers)
        helper_cleanup = cleanup_helpers()
        metadata["helper_cleanup"] = helper_cleanup
        cleanup_errors.extend(helper_cleanup["errors"])
        if not helper_cleanup["verified"] and not helper_cleanup["errors"]:
            cleanup_errors.append("owned helper container cleanup unverified")
        for role in reversed(started):
            try:
                stopped = docker("stop", "--time", "30", names[role], required=False)
                require(stopped.returncode == 0, role + " stop: " + stopped.stderr.strip())
            except Exception as exc:
                cleanup_errors.append(str(exc))
                try:
                    docker("kill", names[role], required=False)
                except Exception as kill_error:
                    cleanup_errors.append(str(kill_error))
        for role, monitor in monitors.items():
            try:
                monitor.finish()
            except Exception as exc:
                cleanup_errors.append(role + " log cleanup: " + str(exc))
        metadata["containers_after_stop"] = {}
        for role in started:
            try:
                state = inspect(role)
                metadata["containers_after_stop"][role] = state
                require(not state["state"]["Running"], role + " still running after cleanup")
            except Exception as exc:
                cleanup_errors.append(role + " final inspect: " + str(exc))
        metadata["cleanup_errors"] = cleanup_errors
        metadata["network_created"] = network_created
        metadata["phase"] = "stopped"
        save(out / "metadata.json", metadata)
        save(out / "logs.json", {role: monitor.report() for role, monitor in monitors.items()})
        if primary_error is None:
            require(not cleanup_errors, "cleanup failed; see metadata.json")
    for role, monitor in monitors.items():
        logs = monitor.report()
        require(logs["errors"] == 0 and logs["reader_failure"] is None, role + " final error log")
        require(logs["reader_exit_code"] == 0, role + " log reader failed")
    for role in started:
        state = metadata["containers_after_stop"][role]
        require(not state["state"]["Running"] and state["state"]["ExitCode"] == 0
                and not state["state"]["OOMKilled"] and state["restart_count"] == 0,
                role + " final state/exit/OOM/restart")
    # The verifier already checked all-state API convergence. Validate stopped
    # physical stores too, including their final complete WAL set.
    from contextlib import closing
    import sqlite3
    for role, filename in (("broker", "broker-data/mq.db"), ("outbox", "outbox-data/outbox.db")):
        db = out / filename
        require(db.is_file(), role + " database missing")
        uri = db.resolve().as_uri() + "?mode=ro"
        wal = Path(str(db) + "-wal")
        if not wal.exists() or wal.stat().st_size == 0:
            uri += "&immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            require(conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], role + " integrity failed")
            require(not conn.execute("PRAGMA foreign_key_check").fetchall(), role + " foreign-key errors")
            require(conn.execute(
                "SELECT 1 FROM messages m LEFT JOIN queues q ON q.name=m.queue "
                "WHERE q.name IS NULL LIMIT 1").fetchone() is None,
                role + " message-parent invariant failed")
            require(conn.execute("SELECT COUNT(*) FROM messages").fetchone() == (0,), role + " retained messages")
            if role == "outbox":
                require(conn.execute("SELECT COUNT(*) FROM soak_business").fetchone() == (0,),
                        "outbox retained business rows")
    report["logs"] = {role: monitor.report() for role, monitor in monitors.items()}
    require(shutil.disk_usage(out).free >= 10 * GIB and tree_size(out) <= 2 * GIB,
            "final host free space or evidence budget exceeded")
    for directory in ("broker-data", "outbox-data"):
        require(tree_size(out / directory) <= 512 * MIB, "final data directory budget: " + directory)
    report["final_database_checks"] = (
        "integrity_check, foreign_key_check, message-parent invariant, zero messages: "
        "both stores; zero outbox business rows")
    report["runner_result_sha256"] = file_hash(out / "runner" / "result.json")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker-image", required=True)
    parser.add_argument("--runner-image", required=True)
    parser.add_argument("--expected-revision", required=True)
    parser.add_argument("--expected-version", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--duration-seconds", type=int, default=86400)
    parser.add_argument("--docker", default="docker")
    parser.add_argument("--allow-dirty", action="store_true", help="short smoke only")
    parser.add_argument("--background", action="store_true", help="detach supervisor and preserve a log/PID")
    args = parser.parse_args()
    require(args.duration_seconds >= 30, "duration must be at least 30 seconds")
    require(re.fullmatch(r"[0-9a-f]{40}", args.expected_revision), "expected revision must be a full SHA")
    require(re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", args.expected_version),
            "expected version must be a plain source version")
    args.output = args.output.resolve()
    require(not args.output.exists(), "output must be a new directory")
    if args.background:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        log = args.output.with_name(args.output.name + ".supervisor.log")
        with log.open("x") as stream:
            proc = subprocess.Popen([sys.executable, "-u", str(Path(__file__).resolve()),
                                     *[value for value in sys.argv[1:] if value != "--background"]],
                                    stdout=stream, stderr=subprocess.STDOUT, start_new_session=True,
                                    stdin=subprocess.DEVNULL)
        if sys.platform == "darwin" and shutil.which("caffeinate"):
            subprocess.Popen(["caffeinate", "-i", "-w", str(proc.pid)],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        print(json.dumps({"status": "STARTED", "pid": proc.pid, "output": str(args.output), "log": str(log)}))
        return
    args.output.mkdir(parents=True)
    def interrupted(signum, _frame):
        raise RuntimeError("supervisor interrupted by signal " + str(signum))
    signal.signal(signal.SIGTERM, interrupted)
    started = time.time()
    try:
        result = execute(args, args.output)
    except BaseException as exc:
        failed = {"status": "FAIL", "production_ready": False,
                  "error": str(exc), "elapsed_seconds": time.time() - started}
        save(args.output / "result.json", failed)
        save(args.output / "status.json", failed)
        raise
    save(args.output / "result.json", result)
    save(args.output / "status.json", result)
    print(json.dumps({"status": result["status"], "output": str(args.output)}, sort_keys=True))


if __name__ == "__main__":
    main()
