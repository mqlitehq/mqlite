#!/usr/bin/env python3
"""Negative controls for the actual multi-platform image publishing boundary."""
import copy
from contextlib import contextmanager
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("candidate", ROOT / ".github/scripts/image_candidate.py")
candidate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(candidate)
SMOKE_SPEC = importlib.util.spec_from_file_location("release_smoke", ROOT / "test/release_image_smoke.py")
release_smoke = importlib.util.module_from_spec(SMOKE_SPEC)
SMOKE_SPEC.loader.exec_module(release_smoke)
SHA = "1" * 40


def build_info(arch):
    return ("fixture-mqlite: go1.27.1\n\tpath\tgithub.com/mqlitehq/mqlite/cmd/mqlite\n"
            "\tbuild\tGOOS=linux\n\tbuild\tGOARCH=" + arch + "\n\tbuild\tCGO_ENABLED=0\n")


def scratch_layer(arch="amd64", mutate_layer=None):
    dirs = [
        ("data", 0o755),
        ("tmp", 0o1777),
        ("etc", 0o755),
        ("etc/ssl", 0o755),
        ("etc/ssl/certs", 0o755),
        ("usr", 0o755),
        ("usr/local", 0o755),
        ("usr/local/bin", 0o755),
        ("usr/share", 0o755),
        ("usr/share/zoneinfo", 0o755),
        ("usr/share/zoneinfo/Etc", 0o755),
        ("usr/share/licenses", 0o755),
        ("usr/share/licenses/mqlite", 0o755),
        ("usr/share/licenses/mqlite/libsql-client-go", 0o755),
    ]
    files = {
        "usr/local/bin/mqlite": (b"mqlite-bin-" + arch.encode(), 0o755),
        "etc/ssl/certs/ca-certificates.crt": (b"fixture-ca-cert\n", 0o644),
        "usr/share/zoneinfo/UTC": (b"TZif2\n", 0o644),
        "usr/share/licenses/mqlite/LICENSE": (b"MIT\n", 0o644),
        "usr/share/licenses/mqlite/libsql-client-go/LICENSE": (b"MIT\n", 0o644),
        "usr/share/licenses/mqlite/libsql-client-go/NOTICE": (b"NOTICE\n", 0o644),
    }
    extra = []
    if mutate_layer:
        mutate_layer(dirs, files, extra)
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as layer:
        for name, mode in dirs:
            info = tarfile.TarInfo(name)
            info.type = tarfile.DIRTYPE
            info.mode = mode
            layer.addfile(info)
        for name, (content, mode) in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(content)
            info.mode = mode
            layer.addfile(info, io.BytesIO(content))
        for info, data in extra:
            layer.addfile(info, io.BytesIO(data) if data is not None else None)
    return buf.getvalue()


def fixture(path, arches=("amd64", "arm64"), mutate=None, mutate_layer=None):
    files = {}

    def blob(value, media_type):
        raw = value if isinstance(value, bytes) else json.dumps(value).encode()
        digest = candidate.digest(raw)
        files["blobs/sha256/" + digest] = raw
        return {"digest": "sha256:" + digest, "size": len(raw), "mediaType": media_type}

    manifests = []
    for arch in arches:
        layer_raw = scratch_layer(arch, mutate_layer=mutate_layer)
        config = {"architecture": arch, "os": "linux", "rootfs": {"diff_ids": ["sha256:" + candidate.digest(layer_raw)]},
                  "config": {"Labels": {
            "org.opencontainers.image.source": candidate.SOURCE,
            "org.opencontainers.image.revision": SHA,
            "org.opencontainers.image.version": "0.3.0",
        }}}
        if mutate:
            mutate(config)
        item = blob({"config": blob(config, "application/vnd.oci.image.config.v1+json"),
                     "layers": [blob(layer_raw, "application/vnd.oci.image.layer.v1.tar")]},
                    "application/vnd.oci.image.manifest.v1+json")
        item["platform"] = {"os": "linux", "architecture": arch}
        manifests.append(item)
    root = blob({"schemaVersion": 2, "manifests": manifests}, "application/vnd.oci.image.index.v1+json")
    files["index.json"] = json.dumps({"schemaVersion": 2, "manifests": [root]}).encode()
    with tarfile.open(path, "w") as archive:
        for name, raw in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(raw)
            archive.addfile(member, io.BytesIO(raw))
    return root


class CandidateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = self.root / "image.tar"
        self.output = self.root / "checks"
        self.output.mkdir()
        fixture(self.archive)

    @contextmanager
    def verify_commands(self, output, failure=None, failed_arch=None):
        identity = candidate.inspect_archive(self.archive, "0.3.0", SHA)
        download = io.BytesIO()
        with tarfile.open(fileobj=download, mode="w:gz") as archive:
            member = tarfile.TarInfo("trivy")
            member.size = len(b"fixture scanner")
            archive.addfile(member, io.BytesIO(b"fixture scanner"))
        download_bytes = download.getvalue()
        events = {"loaded": [], "removed": [], "scans": [], "smokes": []}
        images = {}
        containers = {}

        def run(*args, **kwargs):
            self.assertFalse((output / "verified.json").exists(), "PASS was written before gates finished")
            if args[:1] == ("skopeo",) and "copy" in args:
                arch = args[args.index("--override-arch") + 1]
                destination, image = args[-1].removeprefix("docker-archive:").split(":", 1)
                images[image] = arch
                with tarfile.open(self.archive) as original:
                    raw = original.extractfile("blobs/sha256/" + identity["images"][arch]["config_digest"][7:]).read()
                files = {"config.json": raw, "manifest.json": json.dumps([
                    {"Config": "config.json", "RepoTags": [image], "Layers": []}]).encode()}
                with tarfile.open(destination, "w") as archive:
                    for name, value in files.items():
                        member = tarfile.TarInfo(name)
                        member.size = len(value)
                        archive.addfile(member, io.BytesIO(value))
            elif args[:1] == (str(output / "trivy"),):
                arch = args[args.index("--platform") + 1].split("/")[1]
                events["scans"].append(arch)
                report = {
                    "SchemaVersion": 2,
                    "ArtifactType": "container_image",
                    "Metadata": {
                        "ImageID": identity["images"][arch]["config_digest"],
                        "DiffIDs": identity["images"][arch]["config"]["rootfs"]["diff_ids"],
                        "ImageConfig": identity["images"][arch]["config"],
                    },
                }
                if arch == failed_arch and failure in ("scan-command", "scan-report"):
                    report["Results"] = [{"Class": "os-pkgs", "Type": "alpine",
                                          "Packages": [{"Name": "busybox"}],
                                          "Vulnerabilities": [{"Severity": "HIGH"}]}]
                Path(args[args.index("--output") + 1]).write_text(json.dumps(report))
                if arch == failed_arch and failure == "scan-command":
                    raise subprocess.CalledProcessError(1, args)
            elif args[:2] == ("docker", "load"):
                with tarfile.open(args[-1]) as archive:
                    image = json.load(archive.extractfile("manifest.json"))[0]["RepoTags"][0]
                events["loaded"].append(image)
            elif args[:3] == ("docker", "image", "inspect"):
                arch = images[args[-1]]
                expected = identity["images"][arch]
                config = copy.deepcopy(expected["config"]["config"])
                config.update({key: value for key, value in candidate.INSPECT_DEFAULTS.items() if key not in config})
                if arch == failed_arch and failure == "loaded-image":
                    config["Labels"]["org.opencontainers.image.revision"] = "wrong"
                return json.dumps([{"Id": expected["config_digest"], "Os": "linux", "Architecture": arch,
                                    "Config": config,
                                    "RootFS": {"Layers": expected["config"]["rootfs"]["diff_ids"]}}]).encode()
            elif args[:2] == ("docker", "create"):
                arch = args[args.index("--platform") + 1].split("/")[1]
                self.assertEqual(args[-1], identity["images"][arch]["config_digest"])
                containers[args[args.index("--name") + 1]] = arch
            elif args[:2] == ("docker", "cp"):
                arch = containers[args[-2].split(":", 1)[0]]
                Path(args[-1]).write_bytes(b"fixture binary: " + arch.encode())
            elif args[:2] == ("docker", "rm"):
                del containers[args[-1]]
            elif args[:3] == ("docker", "image", "rm"):
                self.assertIn(args[-1], events["loaded"])
                events["removed"].append(args[-1])
            elif args[:3] == ("go", "version", "-m"):
                arch = Path(args[-1]).name.removesuffix("-mqlite")
                if arch == failed_arch and failure == "build-info":
                    arch = "arm64" if arch == "amd64" else "amd64"
                return build_info(arch).encode()
            elif len(args) > 1 and args[1] == str(ROOT / "test/release_image_smoke.py"):
                arch = args[args.index("--platform") + 1].split("/")[1]
                self.assertEqual(args[2], identity["images"][arch]["config_digest"])
                events["smokes"].append(arch)
                failed = arch == failed_arch and failure == "smoke"
                kwargs["log"].write_text("FAIL fixture smoke\n" if failed else "PASS fixture smoke\n")
                if failed:
                    raise subprocess.CalledProcessError(1, args)
            else:
                self.fail("unexpected external command: " + repr(args))

        with patch.object(candidate.urllib.request, "urlopen", return_value=io.BytesIO(download_bytes)), \
                patch.object(candidate, "TRIVY_SHA256", candidate.digest(download_bytes)), \
                patch.object(candidate, "command", side_effect=run), patch("builtins.print"):
            yield identity, events
        self.assertFalse(containers, "binary extraction container was not cleaned up")

    def test_verify_pass_requires_both_platforms_and_complete_evidence(self):
        output = self.root / "verify-pass"
        with self.verify_commands(output) as (identity, events):
            candidate.verify(self.archive, output, "0.3.0", SHA)
        self.assertEqual(json.loads((output / "verified.json").read_text()), dict(identity, status="PASS"))
        self.assertFalse((output / "verified.json.tmp").exists())
        binaries = json.loads((output / "binaries.json").read_text())
        self.assertEqual(set(binaries), {"amd64", "arm64"})
        for arch in ("amd64", "arm64"):
            self.assertEqual(binaries[arch]["binary_sha256"], candidate.digest(b"fixture binary: " + arch.encode()))
            self.assertTrue((output / (arch + "-os-scan.json")).is_file())
            self.assertEqual((output / (arch + "-smoke.log")).read_text(), "PASS fixture smoke\n")
        self.assertEqual(events["scans"], ["amd64", "arm64"])
        self.assertEqual(events["smokes"], ["amd64", "arm64"])
        self.assertEqual(len(events["loaded"]), 2)
        self.assertEqual(events["removed"], events["loaded"])

    def test_verify_gate_failures_never_write_pass_and_clean_loaded_images(self):
        for failure in ("scan-command", "scan-report", "loaded-image", "build-info", "smoke"):
            for arch in ("amd64", "arm64"):
                with self.subTest(failure=failure, arch=arch):
                    output = self.root / (failure + "-" + arch)
                    with self.verify_commands(output, failure, arch) as (_, events):
                        expected_error = RuntimeError if failure in ("scan-report", "loaded-image", "build-info") else subprocess.CalledProcessError
                        with self.assertRaises(expected_error):
                            candidate.verify(self.archive, output, "0.3.0", SHA)
                    self.assertFalse((output / "verified.json").exists())
                    self.assertFalse((output / "verified.json.tmp").exists())
                    self.assertEqual(events["scans"], ["amd64"] if arch == "amd64" else ["amd64", "arm64"])
                    completed = [] if arch == "amd64" else ["amd64"]
                    expected_smokes = completed + ([arch] if failure == "smoke" else [])
                    self.assertEqual(events["smokes"], expected_smokes)
                    expected_loaded = len(completed) + (1 if failure in ("loaded-image", "build-info", "smoke") else 0)
                    self.assertEqual(len(events["loaded"]), expected_loaded)
                    self.assertEqual(events["removed"], events["loaded"])

    def test_loaded_image_accepts_only_documented_extra_defaults(self):
        defaults = {
            "Hostname": "", "Domainname": "", "Image": "", "MacAddress": "",
            "AttachStdin": False, "AttachStdout": False, "AttachStderr": False,
            "Tty": False, "OpenStdin": False, "StdinOnce": False,
            "NetworkDisabled": False, "StopTimeout": None,
            "Cmd": None, "Entrypoint": None, "Env": None, "Labels": None,
            "OnBuild": None, "Volumes": None, "User": "", "WorkingDir": "",
        }
        self.assertEqual(candidate.INSPECT_DEFAULTS, defaults)
        for arch in ("amd64", "arm64"):
            expected = {"config": {}, "rootfs": {"diff_ids": ["sha256:first", "sha256:second"]}}
            actual = {"Config": {}, "RootFS": {"Layers": expected["rootfs"]["diff_ids"]},
                      "Os": "linux", "Architecture": arch}
            candidate.check_loaded_image(actual, expected, arch)
            actual["Config"] = copy.deepcopy(defaults)
            candidate.check_loaded_image(actual, expected, arch)
            self.assertEqual(actual["Config"], defaults, "comparison mutated inspect evidence")
            for key, default in defaults.items():
                for wrong in (True, 0, "unexpected", [], {}):
                    with self.subTest(arch=arch, field=key, wrong=wrong):
                        actual["Config"] = {key: wrong}
                        with self.assertRaisesRegex(RuntimeError, "Config." + key):
                            candidate.check_loaded_image(actual, expected, arch)
                # Defaults present in the source are part of its exact identity too.
                expected["config"] = {key: default}
                actual["Config"] = {key: default}
                candidate.check_loaded_image(actual, expected, arch)
                actual["Config"] = {}
                with self.assertRaisesRegex(RuntimeError, "Config." + key):
                    candidate.check_loaded_image(actual, expected, arch)
                expected["config"] = {}
            for value in (None, False, "", 0):
                actual["Config"] = {"UnexpectedField": value}
                with self.assertRaisesRegex(RuntimeError, "Config.UnexpectedField"):
                    candidate.check_loaded_image(actual, expected, arch)

    def test_loaded_image_rejects_every_behavior_platform_and_layer_change(self):
        config = {"Env": ["MQLITE_DB=/data/queue.db", "MQLITE_SYNC=FULL"],
                  "Entrypoint": ["/usr/local/bin/mqlite"], "Cmd": ["serve"],
                  "WorkingDir": "/data", "User": "1000", "Labels": {"revision": SHA},
                  "ExposedPorts": {"6754/tcp": {}}, "Volumes": {"/data": {}},
                  "StopSignal": "SIGTERM", "Healthcheck": {"Test": ["CMD", "true"]},
                  "ArgsEscaped": False, "OnBuild": ["RUN true"], "Shell": ["/bin/sh", "-c"]}
        for arch in ("amd64", "arm64"):
            expected = {"config": config, "rootfs": {"diff_ids": ["sha256:first", "sha256:second"]}}
            original = {"Config": copy.deepcopy(config), "Os": "linux", "Architecture": arch,
                        "RootFS": {"Layers": list(expected["rootfs"]["diff_ids"])}}
            candidate.check_loaded_image(original, expected, arch)
            for key in config:
                for operation in ("remove", "change"):
                    actual = copy.deepcopy(original)
                    if operation == "remove":
                        del actual["Config"][key]
                    else:
                        actual["Config"][key] = "changed-secret-do-not-print"
                    with self.subTest(arch=arch, field=key, operation=operation):
                        with self.assertRaisesRegex(RuntimeError, "Config." + key) as error:
                            candidate.check_loaded_image(actual, expected, arch)
                        self.assertNotIn("changed-secret-do-not-print", str(error.exception))
            for key, wrong in (("Os", "windows"), ("Architecture", "arm64" if arch == "amd64" else "amd64")):
                actual = copy.deepcopy(original)
                actual[key] = wrong
                with self.assertRaisesRegex(RuntimeError, key):
                    candidate.check_loaded_image(actual, expected, arch)
            for layers in ([], ["sha256:first"], ["sha256:second", "sha256:first"],
                           ["sha256:first", "sha256:second", "sha256:extra"]):
                actual = copy.deepcopy(original)
                actual["RootFS"]["Layers"] = layers
                with self.assertRaisesRegex(RuntimeError, "RootFS.Layers"):
                    candidate.check_loaded_image(actual, expected, arch)

    def test_binary_build_info_requires_each_setting_once_for_each_platform(self):
        for arch in ("amd64", "arm64"):
            valid = build_info(arch)
            candidate.check_build_info(valid, arch)
            fields = (("path", "github.com/mqlitehq/mqlite/cmd/mqlite", "example.com/wrong"),
                      ("GOOS", "linux", "windows"),
                      ("GOARCH", arch, "arm64" if arch == "amd64" else "amd64"),
                      ("CGO_ENABLED", "0", "1"))
            for key, expected, wrong in fields:
                line = "\tpath\t" + expected + "\n" if key == "path" else "\tbuild\t" + key + "=" + expected + "\n"
                for mutation, changed in (("missing", valid.replace(line, "")),
                                          ("duplicate", valid + line),
                                          ("wrong", valid.replace(line, line.replace(expected, wrong)))):
                    with self.subTest(arch=arch, key=key, mutation=mutation):
                        with self.assertRaises(RuntimeError):
                            candidate.check_build_info(changed, arch)

    def test_verify_binary_evidence_write_failure_cannot_leave_pass(self):
        output = self.root / "verify-write-failure"
        write_text = Path.write_text

        def fail_binary_evidence(path, *args, **kwargs):
            if path == output / "binaries.json":
                raise OSError("fixture disk full writing binaries.json")
            return write_text(path, *args, **kwargs)

        with self.verify_commands(output) as (_, events), \
                patch.object(Path, "write_text", fail_binary_evidence):
            with self.assertRaisesRegex(OSError, "disk full writing binaries.json"):
                candidate.verify(self.archive, output, "0.3.0", SHA)
        self.assertEqual(events["smokes"], ["amd64", "arm64"])
        self.assertEqual(len(events["loaded"]), 2)
        self.assertEqual(events["removed"], events["loaded"])
        self.assertFalse((output / "verified.json").exists())
        self.assertFalse((output / "verified.json.tmp").exists())

    def test_smoke_run_timeout_hides_generated_token_and_cleans_resources(self):
        calls = []
        args = SimpleNamespace(docker="docker", image="fixture-image", platform="linux/arm64",
                               expected_version="0.3.0", expected_revision=SHA)
        labels = {"org.opencontainers.image." + name: value for name, value in (
            ("source", candidate.SOURCE), ("version", "0.3.0"), ("revision", SHA))}

        def run(argv, **kwargs):
            calls.append(argv)
            stdout = ""
            if argv[1:3] == ["image", "inspect"]:
                stdout = json.dumps([{"Os": "linux", "Architecture": "arm64", "Config": {"Labels": labels}}])
            elif argv[1] == "run":
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
            elif argv[1:3] != ["volume", "create"] and argv[1] not in ("logs", "rm", "volume"):
                self.fail("unexpected smoke command: " + repr(argv))
            return subprocess.CompletedProcess(argv, 0, stdout=stdout, stderr="")

        with patch.object(release_smoke.subprocess, "run", side_effect=run), patch("builtins.print") as output:
            with self.assertRaisesRegex(RuntimeError, "docker run timed out after 60 seconds") as failure:
                release_smoke.smoke(args)
        self.assertNotIn("mqk_", str(failure.exception))
        self.assertNotIn("MQLITE_TOKENS", str(failure.exception))
        self.assertTrue(failure.exception.__suppress_context__)
        printed = " ".join(str(call.args) for call in output.call_args_list)
        self.assertNotIn("mqk_", printed)
        self.assertNotIn("MQLITE_TOKENS", printed)
        started = next(call for call in calls if call[1] == "run")
        self.assertTrue(any(value.startswith("MQLITE_TOKENS=mqk_") for value in started))
        container = started[started.index("--name") + 1]
        volume = next(call[-1] for call in calls if call[1:3] == ["volume", "create"])
        self.assertIn(["docker", "rm", "--force", container], calls)
        self.assertIn(["docker", "volume", "rm", "--force", volume], calls)

    def test_complete_oci_inventory_and_every_provenance_field(self):
        actual = candidate.inspect_archive(self.archive, "0.3.0", SHA)
        self.assertEqual(set(actual["images"]), {"amd64", "arm64"})
        for arches in (("amd64",), ("arm64",), ("amd64", "amd64"), ("amd64", "arm64", "riscv64"), ()):
            with self.subTest(arches=arches):
                fixture(self.archive, arches)
                with self.assertRaises(RuntimeError):
                    candidate.inspect_archive(self.archive, "0.3.0", SHA)
        for field in ("source", "version", "revision"):
            with self.subTest(field=field):
                fixture(self.archive, mutate=lambda cfg: cfg["config"]["Labels"].update({
                    "org.opencontainers.image." + field: "wrong"}))
                with self.assertRaises(RuntimeError):
                    candidate.inspect_archive(self.archive, "0.3.0", SHA)
        for field, value in (("architecture", "riscv64"), ("os", "windows")):
            fixture(self.archive, mutate=lambda cfg: cfg.update({field: value}))
            with self.assertRaises(RuntimeError):
                candidate.inspect_archive(self.archive, "0.3.0", SHA)

    def test_rehashed_graph_and_corrupted_blob_are_distinct_failures(self):
        raw = self.archive.read_bytes()
        self.assertIn(b"mqlite-bin-amd64", raw)
        self.archive.write_bytes(raw.replace(b"mqlite-bin-amd64", b"MQLITE-BIN-AMD64"))
        with self.assertRaisesRegex(RuntimeError, "blob size/digest"):
            candidate.inspect_archive(self.archive, "0.3.0", SHA)

    def test_scratch_layer_allowlist_rejects_unexpected_or_missing_files(self):
        def valid_zoneinfo_links(dirs, files, extra):
            rel = tarfile.TarInfo("usr/share/zoneinfo/Etc/GMT")
            rel.type = tarfile.SYMTYPE
            rel.linkname = "../UTC"
            abs_link = tarfile.TarInfo("usr/share/zoneinfo/GMT0")
            abs_link.type = tarfile.SYMTYPE
            abs_link.linkname = "/usr/share/zoneinfo/UTC"
            extra.extend([(rel, None), (abs_link, None)])

        candidate.check_scratch_layers([scratch_layer("amd64", mutate_layer=valid_zoneinfo_links)])

        with self.assertRaisesRegex(RuntimeError, "no layers"):
            candidate.check_scratch_layers([])

        def add_file(path, data=b"x", mode=0o644):
            return lambda dirs, files, extra: files.__setitem__(path, (data, mode))

        def add_dir(path):
            return lambda dirs, files, extra: dirs.append((path, 0o755))

        def drop_file(path):
            return lambda dirs, files, extra: files.pop(path)

        def drop_dir(path):
            return lambda dirs, files, extra: dirs.__setitem__(
                slice(None), [(n, m) for n, m in dirs if n != path])

        def add_link(path, target, link_type=tarfile.SYMTYPE):
            def mutate(dirs, files, extra):
                info = tarfile.TarInfo(path)
                info.type = link_type
                info.linkname = target
                extra.append((info, None))
            return mutate

        def add_fifo(path):
            def mutate(dirs, files, extra):
                info = tarfile.TarInfo(path)
                info.type = tarfile.FIFOTYPE
                extra.append((info, None))
            return mutate

        cases = [
            ("unexpected shell binary", add_file("bin/sh", b"#!/bin/sh", 0o755)),
            ("unexpected apk db", add_file("lib/apk/db/installed", b"P:busybox\n")),
            ("unexpected dir", add_dir("var")),
            ("whiteout entry", add_file("usr/local/bin/.wh.mqlite", b"")),
            ("path traversal", add_file("usr/../etc/passwd", b"root:x:0:0")),
            ("absolute path", add_file("/etc/passwd", b"root:x:0:0")),
            ("symlink outside zoneinfo", add_link("usr/local/bin/sh", "/usr/local/bin/mqlite")),
            ("zoneinfo symlink escape", add_link("usr/share/zoneinfo/escape", "../../local/bin/mqlite")),
            ("hardlink outside zoneinfo", add_link("usr/local/bin/other", "usr/local/bin/mqlite", tarfile.LNKTYPE)),
            ("fifo entry", add_fifo("tmp/pipe")),
            ("missing data dir", drop_dir("data")),
            ("missing tmp dir", drop_dir("tmp")),
            ("missing mqlite binary", drop_file("usr/local/bin/mqlite")),
            ("missing ca certs", drop_file("etc/ssl/certs/ca-certificates.crt")),
            ("missing zoneinfo UTC", drop_file("usr/share/zoneinfo/UTC")),
            ("missing LICENSE", drop_file("usr/share/licenses/mqlite/LICENSE")),
            ("missing libsql LICENSE", drop_file("usr/share/licenses/mqlite/libsql-client-go/LICENSE")),
            ("missing libsql NOTICE", drop_file("usr/share/licenses/mqlite/libsql-client-go/NOTICE")),
            ("empty ca certs", add_file("etc/ssl/certs/ca-certificates.crt", b"")),
            ("non-executable mqlite", add_file("usr/local/bin/mqlite", b"mqlite-bin", 0o644)),
        ]
        for label, mutator in cases:
            with self.subTest(case=label):
                with self.assertRaises(RuntimeError):
                    candidate.check_scratch_layers([scratch_layer("amd64", mutate_layer=mutator)])

    def test_unknown_empty_wrong_platform_and_vulnerable_scans_fail_closed(self):
        diff_ids = ["sha256:" + "a" * 64]
        clean = {
            "SchemaVersion": 2,
            "ArtifactType": "container_image",
            "Metadata": {
                "ImageID": "sha256:config",
                "DiffIDs": diff_ids,
                "ImageConfig": {"architecture": "arm64", "os": "linux"},
            },
        }
        candidate.check_scan(clean, "arm64", "sha256:config", diff_ids)
        mutations = [
            lambda r: r.update(SchemaVersion=1),
            lambda r: r.update(ArtifactType="filesystem"),
            lambda r: r["Metadata"].update(ImageID="sha256:other"),
            lambda r: r["Metadata"].update(DiffIDs=["sha256:" + "b" * 64]),
            lambda r: r["Metadata"].update(DiffIDs=[]),
            lambda r: r["Metadata"]["ImageConfig"].update(architecture="amd64"),
            lambda r: r["Metadata"]["ImageConfig"].update(os="windows"),
            lambda r: r["Metadata"].update(OS={"Family": "alpine", "Name": "3.24.1"}),
            lambda r: r.update(Results=[{"Class": "os-pkgs", "Type": "alpine", "Packages": [{"Name": "busybox"}]}]),
            lambda r: r.update(Results=[{"Class": "lang-pkgs", "Packages": [{"Name": "unexpected"}]}]),
        ]
        for severity in ("HIGH", "CRITICAL"):
            bad = copy.deepcopy(clean)
            bad["Results"] = [{"Vulnerabilities": [{"Severity": severity}]}]
            with self.assertRaises(RuntimeError):
                candidate.check_scan(bad, "arm64", "sha256:config", diff_ids)
        for mutation in mutations:
            bad = copy.deepcopy(clean)
            mutation(bad)
            with self.assertRaises(RuntimeError):
                candidate.check_scan(bad, "arm64", "sha256:config", diff_ids)

    def test_no_publish_after_missing_failed_or_changed_candidate(self):
        identity = candidate.inspect_archive(self.archive, "0.3.0", SHA)
        for status, change in ((None, False), ("FAIL", False), ("PASS", True)):
            if status:
                evidence = dict(identity, status=status)
                if change:
                    evidence["archive_sha256"] = "0" * 64
                (self.output / "verified.json").write_text(json.dumps(evidence))
            with patch.object(candidate, "command") as run:
                with self.assertRaises((RuntimeError, FileNotFoundError)):
                    candidate.publish(self.archive, self.output, "0.3.0", SHA, "")
                run.assert_not_called()

    def test_stable_and_rc_publish_only_the_original_index_and_allowed_tags(self):
        identity = candidate.inspect_archive(self.archive, "0.3.0", SHA)
        with tarfile.open(self.archive) as archive:
            raw_index = archive.extractfile("blobs/sha256/" + identity["index_digest"][7:]).read()
        image = "ghcr.io/mqlitehq/mqlite"
        for version, tags in (("0.3.0", [image + ":0.3.0", image + ":0.3", image + ":latest"]),
                              ("0.3.0-rc.1", [image + ":0.3.0-rc.1"])):
            identity["version"] = version
            (self.output / "verified.json").write_text(json.dumps(dict(identity, status="PASS")))
            with patch.dict("os.environ", GITHUB_REPOSITORY="mqlitehq/mqlite"), \
                    patch.object(candidate, "inspect_archive", return_value=identity), \
                    patch("builtins.print"), \
                    patch.object(candidate, "command", return_value=raw_index) as run:
                candidate.publish(self.archive, self.output, version, SHA, ",".join(tags))
                self.assertEqual(run.call_count, len(tags) * 2)
                for index, tag in enumerate(tags):
                    self.assertEqual(run.call_args_list[index * 2].args,
                                     ("skopeo", "copy", "--all", "--preserve-digests",
                                      "oci-archive:" + str(self.archive), "docker://" + tag))
                for bad in ([], tags + [image + ":extra"], [image + ":latest"], tags * 2):
                    run.reset_mock()
                    with self.assertRaises(RuntimeError):
                        candidate.publish(self.archive, self.output, version, SHA, ",".join(bad))
                    run.assert_not_called()
                run.return_value = b"changed remote index"
                with self.assertRaisesRegex(RuntimeError, "published index digest mismatch"):
                    candidate.publish(self.archive, self.output, version, SHA, ",".join(tags))

    def test_compose_files_use_native_healthcheck_for_scratch_broker(self):
        # The runtime image is FROM scratch (no sh, wget, or curl). Keep every
        # shipped Compose broker service aligned on native `mqlite healthcheck`.
        for rel in ("docker-compose.yml", "ops/observability/compose.yaml"):
            text = (ROOT / rel).read_text()
            self.assertIn("mqlite", text)
            self.assertRegex(text, r'test:\s*\["?CMD"?,\s*"?mqlite"?,\s*"?healthcheck"?\]',
                             rel + " broker healthcheck must use native `mqlite healthcheck`")
            broker_block = text.split("\n  prometheus:", 1)[0]
            self.assertNotIn("wget", broker_block, rel + " broker service must not invoke wget")
            self.assertNotIn("/bin/sh", broker_block, rel + " broker service must not invoke /bin/sh")


if __name__ == "__main__":
    unittest.main()
