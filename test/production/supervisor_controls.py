#!/usr/bin/env python3
"""Independent bounded supervisor controls; these are not a broker soak."""
import argparse
import ast
import copy
import errno
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
PARSER = argparse.ArgumentParser(description=__doc__)
PARSER.add_argument("--output", required=True, type=Path, help="new control evidence directory")
ARGS = PARSER.parse_args()
HERE = ARGS.output.resolve()
HERE.mkdir(parents=True, exist_ok=False)
SOURCE = Path(__file__).resolve().with_name("run.py")
SOURCE_TEXT = SOURCE.read_text()
SOURCE_HASH = hashlib.sha256(SOURCE_TEXT.encode()).hexdigest()
spec = importlib.util.spec_from_file_location('production_supervisor_under_test', SOURCE)
SUP = importlib.util.module_from_spec(spec)
spec.loader.exec_module(SUP)
DETAILS = {}


def actual_guard(message, namespace):
    """Execute the exact guard AST from run.py, without copying its condition."""
    matches = [node for node in ast.walk(ast.parse(SOURCE_TEXT))
               if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
               and isinstance(node.value.func, ast.Name) and node.value.func.id == 'require'
               and any(isinstance(child, ast.Constant) and isinstance(child.value, str)
                       and message in child.value for child in ast.walk(node))]
    if len(matches) != 1:
        raise AssertionError('expected exactly one source guard: ' + message)
    scope = dict(SUP.__dict__)
    scope.update(namespace)
    exec(compile(ast.Module(body=matches, type_ignores=[]), str(SOURCE), 'exec'), scope)


class Controls(unittest.TestCase):
    def setUp(self):
        self.temp = Path(tempfile.mkdtemp(prefix='case-', dir=HERE))
        self.addCleanup(shutil.rmtree, self.temp)
        self.fake = self.temp / 'fake-docker'
        self.fake.write_text('#!' + sys.executable + '\n' + '''
import json
from pathlib import Path
import sys
import time
root = Path(__file__).resolve().parent
assert sys.argv[1:4] == ['logs', '--follow', '--timestamps'], sys.argv
case = json.loads((root / (sys.argv[4] + '.json')).read_text())
for line in case['lines']:
    sys.stdout.buffer.write(line.encode())
    sys.stdout.buffer.flush()
    if case.get('interval'):
        time.sleep(case['interval'])
if case.get('wait'):
    until = time.monotonic() + 8
    while not (root / 'release').exists() and time.monotonic() < until:
        time.sleep(0.01)
sys.exit(case.get('exit', 0))
''')
        self.fake.chmod(0o700)

    def monitor(self, name, lines, **options):
        (self.temp / (name + '.json')).write_text(json.dumps(dict(lines=lines, **options)))
        monitor = SUP.Logs(str(self.fake), name, self.temp / (name + '-summary.json'))
        def cleanup():
            (self.temp / 'release').touch()
            monitor.finish()
        self.addCleanup(cleanup)
        return monitor

    def wait_lines(self, monitor, count):
        until = time.monotonic() + 3
        while monitor.report()['lines'] < count and time.monotonic() < until:
            time.sleep(0.005)
        self.assertGreaterEqual(monitor.report()['lines'], count)

    def test_01_normal_info_and_warning_stream(self):
        lines = ['2026-09-06T00:00:00Z INFO listening port=6754\n',
                 '2026-09-06T00:00:01Z WARN retrying attempt=1\n',
                 '2026-09-06T00:00:02Z {"level":"info","message":"ready"}\n',
                 '2026-09-06T00:00:03Z level=warn temporary backoff\n']
        monitor = self.monitor('normal', lines, interval=0.01)
        monitor.finish()
        report = monitor.report()
        self.assertEqual(report['lines'], len(lines))
        self.assertEqual(report['errors'], 0)
        self.assertIsNone(report['reader_failure'])
        self.assertEqual(report['reader_exit_code'], 0)
        self.assertEqual(report['sha256'], hashlib.sha256(''.join(lines).encode()).hexdigest())
        DETAILS['normal'] = report

    def test_02_error_severity_surface_and_persistent_first_samples(self):
        severities = ['ERRO background loop failed', 'ERROR background loop failed',
                      'FATAL shutdown failed', 'PANIC unexpected state', 'panic: unexpected state',
                      'fatal error: all goroutines asleep', 'level=error storage failure',
                      '{"level":"error","message":"storage failure"}',
                      'erro lowercase', 'fatal lowercase', 'ERROR: colon severity']
        lines = ['2026-09-06T00:00:00Z ' + message + '\n' for message in severities]
        lines += ['2026-09-06T00:00:00Z ERRO repeated ' + str(i) + '\n' for i in range(30)]
        monitor = self.monitor('severities', lines, interval=0.002, wait=True)
        self.wait_lines(monitor, len(lines))
        persisted = json.loads((self.temp / 'severities-summary.json').read_text())
        self.assertEqual(persisted['errors'], len(lines))
        self.assertEqual(persisted['first_errors'], [line.rstrip() for line in lines[:20]])
        self.assertEqual(persisted['sha256'], hashlib.sha256(''.join(lines).encode()).hexdigest())
        self.assertIsNone(monitor.proc.poll(), 'summary must be persisted before stream exit')
        with self.assertRaisesRegex(RuntimeError, 'unexpected error log'):
            actual_guard('unexpected error log; see log summary', {'role': 'broker', 'logs': monitor.report()})
        (self.temp / 'release').touch()
        monitor.finish()
        DETAILS['error_severities'] = monitor.report()

    def test_03_continuous_stream_early_exit_is_rejected_even_with_exit_zero(self):
        monitor = self.monitor('continuous', ['INFO initial ready\n'], wait=True)
        self.wait_lines(monitor, 1)
        namespace = {'role': 'broker', 'value': {'state': {'Running': True}},
                     'monitors': {'broker': monitor}}
        actual_guard('continuous log reader stopped unexpectedly', namespace)
        (self.temp / 'release').touch()
        monitor.finish()
        self.assertEqual(monitor.report()['reader_exit_code'], 0)
        with self.assertRaisesRegex(RuntimeError, 'continuous log reader stopped'):
            actual_guard('continuous log reader stopped unexpectedly', namespace)
        namespace['value']['state']['Running'] = False
        actual_guard('continuous log reader stopped unexpectedly', namespace)
        DETAILS['early_exit_zero'] = monitor.report()

    def test_04_nonzero_exit_and_reader_failure_fail_the_actual_guards(self):
        monitor = self.monitor('nonzero', ['INFO log process exits unsuccessfully\n'], exit=7)
        monitor.finish()
        self.assertEqual(monitor.report()['reader_exit_code'], 7)
        with self.assertRaisesRegex(RuntimeError, 'log reader failed'):
            actual_guard(' log reader failed', {'role': 'broker', 'logs': monitor.report()})
        DETAILS['nonzero_exit'] = monitor.report()
        oversized = self.monitor('oversized', ['x' * (SUP.MIB + 1) + '\n'])
        oversized.finish()
        self.assertIn('oversized log line', oversized.report()['reader_failure'])
        with self.assertRaisesRegex(RuntimeError, 'unexpected error log'):
            actual_guard('unexpected error log; see log summary', {'role': 'broker', 'logs': oversized.report()})
        DETAILS['reader_failure'] = oversized.report()

    def test_05_directory_sampling_tolerates_real_pending_file_and_directory_churn(self):
        root = self.temp / 'evidence'
        root.mkdir()
        stable_bytes = 0
        for i in range(4):
            data = bytes([i]) * (1024 + i)
            (root / ('stable-' + str(i))).write_bytes(data)
            stable_bytes += len(data)
        stop = threading.Event()
        failures, operations = [], [0, 0]
        def mutate(index):
            try:
                while not stop.is_set():
                    pending = root / ('pending-' + str(index))
                    pending.mkdir()
                    (pending / 'manifest.json').write_bytes(b'x' * 32)
                    (pending / 'ack.tmp').write_bytes(b'y' * 48)
                    (pending / 'ack.tmp').replace(pending / 'ack.json')
                    (pending / 'manifest.json').unlink()
                    (pending / 'ack.json').unlink()
                    pending.rmdir()
                    operations[index] += 1
            except BaseException as exc:
                failures.append(repr(exc))
        workers = [threading.Thread(target=mutate, args=(i,)) for i in range(2)]
        for worker in workers:
            worker.start()
        readings = []
        try:
            for _ in range(2000):
                measured = SUP.tree_size(root)
                self.assertGreaterEqual(measured, stable_bytes)
                readings.append(measured)
        finally:
            stop.set()
            for worker in workers:
                worker.join(timeout=5)
                self.assertFalse(worker.is_alive())
        self.assertFalse(failures)
        self.assertTrue(all(count > 10 for count in operations), operations)
        self.assertEqual(SUP.tree_size(root), stable_bytes)
        DETAILS['directory_churn'] = {'samples': len(readings), 'mutations_per_worker': operations,
                                      'stable_bytes': stable_bytes, 'min_bytes': min(readings), 'max_bytes': max(readings)}

    def test_06_real_permission_failure_and_injected_io_errors_are_not_swallowed(self):
        root = self.temp / 'permission'
        nested = root / 'restricted'
        nested.mkdir(parents=True)
        target = nested / 'retained.json'
        target.write_text('retained evidence')
        self.assertNotEqual(os.geteuid(), 0, 'real permission control requires a non-root account')
        nested.chmod(0)
        try:
            with self.assertRaises(PermissionError):
                SUP.tree_size(root)
        finally:
            nested.chmod(0o700)
        original_stat = os.stat
        def stat_io(path, *args, **kwargs):
            if Path(path) == target:
                raise OSError(errno.EIO, 'injected stat I/O failure', str(path))
            return original_stat(path, *args, **kwargs)
        with patch.object(SUP.os, 'stat', side_effect=stat_io):
            with self.assertRaises(OSError) as caught:
                SUP.tree_size(root)
        self.assertEqual(caught.exception.errno, errno.EIO)
        original_scandir = os.scandir
        def scandir_io(path):
            if Path(path) == nested:
                raise OSError(errno.EIO, 'injected walk I/O failure', str(path))
            return original_scandir(path)
        with patch.object(SUP.os, 'scandir', side_effect=scandir_io):
            with self.assertRaises(OSError) as caught:
                SUP.tree_size(root)
        self.assertEqual(caught.exception.errno, errno.EIO)
        self.assertEqual(SUP.tree_size(root), len('retained evidence'))
        DETAILS['filesystem_errors'] = {'real_EACCES_rejected': True, 'injected_stat_EIO_rejected': True,
                                         'injected_walk_EIO_rejected': True}

    def test_07_completed_workload_is_bound_to_this_run_and_interval(self):
        root = self.temp / "verdict"
        (root / "runner").mkdir(parents=True)
        provenance = {"run_id": "control-candidate", "source_sha": "a" * 40,
                      "images": {"broker": {"id": "sha256:candidate"}}}
        result = {"status": "SMOKE", "production_ready": False, "requested_seconds": 60,
                  "validated_activity_seconds": 60, "elapsed_seconds": 61}
        details = {"provenance": provenance, "config": {
            "duration_ns": 60_000_000_000, "endpoint": "http://broker:6754",
            "outbox_db": "/data/outbox.db", "evidence": "/evidence/runner",
            "token_env": "MQLITE_TOKEN"}}
        def write(r, d, p):
            SUP.save(root / "runner" / "result.json", r)
            SUP.save(root / "runner" / "metadata.json", d)
            SUP.save(root / "provenance.json", p)
        write(result, details, provenance)
        self.assertEqual(SUP.verify_runner(root, "SMOKE", 60, provenance, 65), result)
        variants = [
            ("result", "status", "PASS"), ("result", "production_ready", True),
            ("result", "requested_seconds", 86400), ("result", "validated_activity_seconds", 59),
            ("result", "elapsed_seconds", 59), ("result", "elapsed_seconds", 66),
            ("result", "elapsed_seconds", float("nan")),
            ("config", "duration_ns", 86_400_000_000_000),
            ("config", "endpoint", "http://different:6754"),
            ("config", "outbox_db", "/data/mq.db"),
            ("config", "evidence", "/evidence/other"), ("config", "token_env", "OTHER_TOKEN"),
            ("metadata-provenance", "source_sha", "b" * 40),
            ("saved-provenance", "run_id", "another-run"),
        ]
        rejected = []
        for target, key, value in variants:
            with self.subTest(target=target, key=key, value=value):
                r, d, p = copy.deepcopy(result), copy.deepcopy(details), copy.deepcopy(provenance)
                destination = {"result": r, "config": d["config"],
                               "metadata-provenance": d["provenance"], "saved-provenance": p}[target]
                destination[key] = value
                write(r, d, p)
                with self.assertRaises(RuntimeError):
                    SUP.verify_runner(root, "SMOKE", 60, provenance, 65)
                rejected.append({"target": target, "field": key, "value": str(value)})
        DETAILS["verdict_binding"] = {"valid_control": True, "rejected_mutations": rejected,
                                      "production_acceptance": False}

    def test_08_final_state_and_physical_outbox_must_both_be_clean(self):
        state = {"state": {"Running": False, "ExitCode": 0, "OOMKilled": False}, "restart_count": 0}
        actual_guard(" final state/exit/OOM/restart", {"role": "runner", "state": state})
        rejected = []
        for key, value in (("Running", True), ("ExitCode", 137), ("OOMKilled", True), ("restart_count", 1)):
            candidate = copy.deepcopy(state)
            if key == "restart_count":
                candidate[key] = value
            else:
                candidate["state"][key] = value
            with self.assertRaises(RuntimeError):
                actual_guard(" final state/exit/OOM/restart", {"role": "runner", "state": candidate})
            rejected.append(key)
        conn = sqlite3.connect(":memory:")
        try:
            conn.execute("CREATE TABLE soak_business (id TEXT)")
            actual_guard("outbox retained business rows", {"conn": conn})
            conn.execute("INSERT INTO soak_business VALUES ('unreconciled')")
            with self.assertRaises(RuntimeError):
                actual_guard("outbox retained business rows", {"conn": conn})
        finally:
            conn.close()
        DETAILS["final_state"] = {"rejected_fields": rejected, "actual_sqlite_business_row_rejected": True}

    def test_09_scratch_cgroup_memory_binding_rejects_wrong_pid_or_missing_fields(self):
        cid = "a" * 64
        limit = 512 * SUP.MIB
        valid = (
            "===DIR===\n/sys/fs/cgroup/docker/" + cid + "\n"
            "===PROCS===\n1\n7\n"
            "===MAX===\n" + str(limit) + "\n"
            "===MEM===\nanon 12345678\nfile 4096\n"
            "===DF===\nFilesystem 1024-blocks Used Available Capacity Mounted on\n"
            "overlay 100000000 50000000 50000000 50% /\n"
        )
        parsed = SUP.parse_cgroup_memory_sample(valid, cid, limit)
        self.assertEqual(parsed["anonymous_bytes"], 12345678)
        self.assertEqual(parsed["file_cache_bytes"], 4096)
        self.assertEqual(parsed["vm_free_bytes"], 50000000 * 1024)
        for label, bad_raw, bad_cid, bad_limit in (
            ("wrong-cid", valid, "b" * 64, limit),
            ("missing-pid1", valid.replace("===PROCS===\n1\n7\n", "===PROCS===\n7\n"), cid, limit),
            ("wrong-memory-max", valid, cid, 256 * SUP.MIB),
            ("missing-max", valid.replace("===MAX===\n" + str(limit) + "\n", ""), cid, limit),
            ("missing-anon", valid.replace("anon 12345678\n", ""), cid, limit),
            ("missing-file", valid.replace("file 4096\n", ""), cid, limit),
            ("missing-df", valid.replace("===DF===\nFilesystem 1024-blocks Used Available Capacity Mounted on\noverlay 100000000 50000000 50000000 50% /\n", ""), cid, limit),
        ):
            with self.subTest(case=label):
                with self.assertRaises((RuntimeError, ValueError)):
                    SUP.parse_cgroup_memory_sample(bad_raw, bad_cid, bad_limit)
        DETAILS["scratch_cgroup_binding"] = {"valid_cid_pid1_limit_bound": True, "rejected_controls": 7}

    def test_10_helper_timeout_cleanup_and_unrelated_isolation(self):
        from unittest.mock import patch
        import subprocess
        import types

        sha = "a" * 40
        version = "0.4.4"
        images = {"broker": "sha256:" + "1" * 64, "runner": "sha256:" + "2" * 64}

        def run_scenario(helper_refuses_stop=False, fail_verify_ps=False):
            containers = {
                "unrelated-host-service": {
                    "Name": "/unrelated-host-service",
                    "Id": "f" * 64,
                    "Image": "sha256:" + "9" * 64,
                    "State": {"Running": True, "ExitCode": 0, "OOMKilled": False},
                    "RestartCount": 0,
                    "Config": {"Labels": {"app": "unrelated"}},
                }
            }
            observed = {"helper_name": None, "helper_labels": {}, "unrelated_touched": False, "ps_calls": 0}

            def parse_labels(argv):
                labels = {}
                for i, tok in enumerate(argv):
                    if tok == "--label" and i + 1 < len(argv) and "=" in argv[i + 1]:
                        k, v = argv[i + 1].split("=", 1)
                        labels[k] = v
                return labels

            def fake_run(argv, **kwargs):
                cmd = argv[1]
                if cmd == "image":
                    lbls = {
                        "org.opencontainers.image.source": "https://github.com/mqlitehq/mqlite",
                        "org.opencontainers.image.revision": sha,
                        "org.opencontainers.image.version": version,
                    }
                    return subprocess.CompletedProcess(
                        argv, 0,
                        json.dumps([{"Os": "linux", "Architecture": "amd64",
                                     "Config": {"Labels": lbls}, "Id": argv[3]}]),
                        "",
                    )
                if cmd == "network":
                    return subprocess.CompletedProcess(argv, 0, "", "")
                if cmd == "run":
                    self.assertIn("--name", argv)
                    name = argv[argv.index("--name") + 1]
                    labels = parse_labels(argv)
                    role = labels.get(SUP.ROLE_LABEL, "unknown")
                    img = images["broker"] if role == "broker" else images["runner"]
                    cid = hashlib.sha256(name.encode()).hexdigest()
                    containers[name] = {
                        "Name": "/" + name, "Id": cid, "Image": img,
                        "State": {"Running": True, "ExitCode": 0, "OOMKilled": False},
                        "RestartCount": 0, "Config": {"Labels": labels},
                    }
                    if role == "helper":
                        observed["helper_name"] = name
                        observed["helper_labels"] = labels
                        raise subprocess.TimeoutExpired(argv, kwargs.get("timeout", 45))
                    return subprocess.CompletedProcess(argv, 0, cid + "\n", "")
                if cmd == "exec":
                    return subprocess.CompletedProcess(
                        argv, 0,
                        json.dumps({"version": version, "schema_version": "7",
                                    "backend": "local file", "auth": True, "ping_ms": 0}),
                        "",
                    )
                if cmd == "ps":
                    observed["ps_calls"] += 1
                    if fail_verify_ps and observed["ps_calls"] >= 2:
                        return subprocess.CompletedProcess(argv, 1, "", "daemon unavailable")
                    filters = [argv[i + 1] for i, t in enumerate(argv) if t == "--filter"]
                    matched = []
                    for cname, item in containers.items():
                        clabels = item["Config"]["Labels"]
                        ok = True
                        for flt in filters:
                            if flt.startswith("label="):
                                k, v = flt[len("label="):].split("=", 1)
                                if clabels.get(k) != v:
                                    ok = False
                        if ok:
                            matched.append(cname)
                    return subprocess.CompletedProcess(argv, 0, "\n".join(matched) + ("\n" if matched else ""), "")
                if cmd == "inspect":
                    target = argv[-1]
                    if target == "unrelated-host-service" or target == "f" * 64:
                        observed["unrelated_touched"] = True
                    for cname, item in containers.items():
                        if target in (cname, item["Id"]):
                            return subprocess.CompletedProcess(argv, 0, json.dumps([item]), "")
                    return subprocess.CompletedProcess(argv, 1, "", "Error: No such object: " + target)
                if cmd in ("stop", "kill", "rm"):
                    target = argv[-1]
                    if target == "unrelated-host-service" or target == "f" * 64:
                        observed["unrelated_touched"] = True
                    for cname, item in list(containers.items()):
                        if target in (cname, item["Id"]):
                            if item["Config"]["Labels"].get(SUP.ROLE_LABEL) == "helper" and helper_refuses_stop:
                                return subprocess.CompletedProcess(argv, 1, "", "cannot stop stubborn helper")
                            if cmd == "rm":
                                del containers[cname]
                            else:
                                item["State"]["Running"] = False
                            return subprocess.CompletedProcess(argv, 0, target + "\n", "")
                    return subprocess.CompletedProcess(argv, 0, "", "")
                raise AssertionError("unexpected docker command: " + repr(argv))

            class FakeLogs:
                def __init__(self, *a):
                    pass
                def finish(self):
                    pass
                def report(self):
                    return {"errors": 0, "reader_failure": None, "reader_exit_code": 0}

            with tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "run"
                out.mkdir()
                args = types.SimpleNamespace(
                    docker="simulation", expected_revision=sha, expected_version=version,
                    allow_dirty=False, duration_seconds=86400,
                    broker_image=images["broker"], runner_image=images["runner"],
                )
                with patch.object(SUP, "Logs", FakeLogs), \
                     patch.object(SUP.subprocess, "run", fake_run), \
                     patch.object(SUP.subprocess, "check_output", side_effect=[sha, ""]), \
                     patch.object(SUP.shutil, "disk_usage", return_value=types.SimpleNamespace(free=32 * SUP.GIB)):
                    with self.assertRaises(subprocess.TimeoutExpired):
                        SUP.execute(args, out)
                meta = json.loads((out / "metadata.json").read_text())
                return meta, containers, observed

        # Case 1: Timed-out helper is named/labeled, stopped, and removed; unrelated container untouched.
        meta_ok, c_ok, obs_ok = run_scenario()
        run_id = meta_ok["run_id"]
        self.assertTrue(obs_ok["helper_name"].startswith(run_id + "-helper-"))
        self.assertEqual(obs_ok["helper_labels"].get(SUP.RUN_ID_LABEL), run_id)
        self.assertEqual(obs_ok["helper_labels"].get(SUP.ROLE_LABEL), "helper")
        self.assertTrue(meta_ok["helper_cleanup"]["verified"])
        self.assertEqual(meta_ok["cleanup_errors"], [])
        self.assertIn(obs_ok["helper_name"], meta_ok["helper_cleanup"]["cleaned"])
        self.assertNotIn(obs_ok["helper_name"], c_ok)
        self.assertTrue(c_ok["unrelated-host-service"]["State"]["Running"])
        self.assertFalse(obs_ok["unrelated_touched"])

        # Case 2: Stubborn timed-out helper cannot be stopped -> verified=False & cleanup_errors non-empty.
        meta_bad, c_bad, obs_bad = run_scenario(helper_refuses_stop=True)
        self.assertFalse(meta_bad["helper_cleanup"]["verified"])
        self.assertTrue(meta_bad["cleanup_errors"])
        self.assertIn(obs_bad["helper_name"], meta_bad["helper_cleanup"]["remaining_running"])
        self.assertTrue(c_bad["unrelated-host-service"]["State"]["Running"])
        self.assertFalse(obs_bad["unrelated_touched"])

        # Case 3: Post-cleanup verification query fails -> verified=False & cleanup_errors non-empty.
        meta_ps, c_ps, obs_ps = run_scenario(fail_verify_ps=True)
        self.assertFalse(meta_ps["helper_cleanup"]["verified"])
        self.assertTrue(meta_ps["cleanup_errors"])
        self.assertTrue(c_ps["unrelated-host-service"]["State"]["Running"])
        self.assertFalse(obs_ps["unrelated_touched"])

        DETAILS["helper_timeout_cleanup"] = {
            "timeout_cleaned_verified": True,
            "stubborn_helper_rejected": True,
            "verify_query_failure_rejected": True,
            "unrelated_host_container_untouched": True,
        }


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Controls)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    unchanged = SOURCE_HASH == hashlib.sha256(SOURCE.read_bytes()).hexdigest()
    passed = result.wasSuccessful() and unchanged
    report = {'control_status': 'PASS' if passed else 'FAIL',
              'production_acceptance': False, 'scope': 'bounded logs, filesystem, verdict/provenance and final-state controls; no workload soak',
              'supervisor': str(SOURCE), 'supervisor_sha256_at_import': SOURCE_HASH,
              'supervisor_sha256_at_end': hashlib.sha256(SOURCE.read_bytes()).hexdigest(),
              'tests': result.testsRun, 'failures': len(result.failures), 'errors': len(result.errors),
              'details': DETAILS}
    (HERE / 'results.json').write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    sys.exit(not passed)
