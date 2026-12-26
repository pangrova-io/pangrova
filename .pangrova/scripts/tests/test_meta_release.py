"""Real release packaging, integrity, identity and Ed25519 signature tests.

The fixture builds a tiny native executable that prints the exact MetaServer
version, packages it through the production `package-meta-release.py` script in
a temporary git repository at a committed source SHA, and exercises the real
`verify-meta-release.py` command, including tampered archive/binary/manifest,
wrong identity, wrong signer and missing signature rejection.
"""
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("meta_release", ROOT / "deploy/release/meta_release.py")
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def compile_stub(directory: Path, name: str, version: str) -> Path:
    source = directory / f"{name}.c"
    binary = directory / name
    source.write_text(
        "#include <stdio.h>\n#include <string.h>\n"
        "int main(int argc, char **argv) {\n"
        "  if (argc == 2 && strcmp(argv[1], \"--version\") == 0) {\n"
        f"    printf(\"meta-server {version}\\n\");\n"
        "    return 0;\n"
        "  }\n"
        "  return 2;\n"
        "}\n"
    )
    for compiler in ("cc", "clang", "gcc"):
        if shutil.which(compiler):
            subprocess.run([compiler, "-O0", "-o", str(binary), str(source)], check=True)
            os.chmod(binary, 0o755)
            return binary
    raise AssertionError("A C compiler is required to build the release fixture executable")


def run_script(name: str, *arguments):
    return subprocess.run(
        [sys.executable, str(ROOT / "deploy/release" / name), *map(str, arguments)],
        capture_output=True, text=True, timeout=120,
    )


class LinuxExecutableTest(unittest.TestCase):
    """Exercise both Linux release formats on every packaging host."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="pangrova-linux-format-")
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "meta-server"
        self.path.touch(mode=0o755)

    @staticmethod
    def elf(machine=62, kind=3):
        # Sectionless ELF64 with code at offset 240 and separately mapped
        # dynamic data at offset 256. ET_EXEC also works without PT_DYNAMIC.
        data = bytearray(304)
        struct.pack_into(
            "<16sHHIQQQIHHHHHH", data, 0, b"\x7fELF\x02\x01\x01", kind, machine, 1,
            0x4000F0, 64, 0, 0, 64, 56, 3 if kind == 3 else 1, 0, 0, 0,
        )
        struct.pack_into("<IIQQQQQQ", data, 64, 1, 5, 0, 0x400000, 0, 256, 320, 4096)
        struct.pack_into("<IIQQQQQQ", data, 120, 1, 6, 256, 0x402100, 0, 48, 48, 4096)
        struct.pack_into("<IIQQQQQQ", data, 176, 2, 6, 256, 0x402100, 0, 48, 48, 8)
        struct.pack_into("<QQ", data, 256, 0x6FFFFFFB, 0x08000001)
        return data

    def check(self, data, target="x86_64-unknown-linux-gnu"):
        self.path.write_bytes(data)
        release.check_binary_format(self.path, target)

    def test_accepts_exec_and_pie_only_for_the_selected_machine(self):
        for arch, machine in (("x86_64", 62), ("aarch64", 183)):
            for kind in (2, 3):
                with self.subTest(arch=arch, kind=kind):
                    self.check(self.elf(machine, kind), f"{arch}-unknown-linux-gnu")
        with self.assertRaisesRegex(release.ReleaseError, "architecture mismatch"):
            self.check(self.elf(183))
        self.path.chmod(0o644)
        with self.assertRaisesRegex(release.ReleaseError, "not marked executable"):
            self.check(self.elf())

    def test_rejects_shared_libraries_even_with_an_executable_entry(self):
        for entries in (
            [(0x6FFFFFFB, 1)],  # DT_FLAGS_1 with DF_1_NOW only
            [(0, 0), (0x6FFFFFFB, 0x08000000)],  # bytes after DT_NULL
            [(0x6FFFFFFB, 0x08000000), (0x6FFFFFFB, 1)],
            [(0x6FFFFFFB, 0x08000000), (5, 1), (6, 2)],  # no terminator
        ):
            with self.subTest(entries=entries), self.assertRaises(release.ReleaseError):
                data = self.elf()
                for index, (tag, value) in enumerate(entries):
                    struct.pack_into("<QQ", data, 256 + 16 * index, tag, value)
                self.check(data)

    def test_rejects_malformed_or_unmapped_elf_tables_and_code(self):
        for field, offset, fmt, value in (
            ("wrong byte order", 5, "B", 2),
            ("wrong ELF version", 20, "I", 0),
            ("relocatable object", 16, "H", 1),
            ("no entry", 24, "Q", 0),
            ("entry in zero-filled tail", 24, "Q", 0x400100),
            ("entry in data", 24, "Q", 0x402100),
            ("program offset", 32, "Q", (1 << 64) - 1),
            ("program entry size", 54, "H", 55),
            ("missing dynamic segment", 56, "H", 2),
            ("program count", 56, "H", 65535),
            ("non-executable load", 68, "I", 4),
            ("segment file size", 96, "Q", 321),
            ("segment alignment", 112, "Q", 3),
            ("duplicate dynamic segment", 120, "I", 2),
            ("unmapped dynamic address", 192, "Q", 0x402108),
            ("partial dynamic entry", 208, "Q", 47),
        ):
            with self.subTest(field=field), self.assertRaises(release.ReleaseError):
                data = self.elf()
                struct.pack_into("<" + fmt, data, offset, value)
                self.check(data)
        for length in (63, 231, 303):
            with self.subTest(length=length), self.assertRaises(release.ReleaseError):
                self.check(self.elf()[:length])


class MetaReleaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = tempfile.TemporaryDirectory(prefix="pangrova-meta-release-fixture-")
        base = Path(cls.fixture.name)
        project = base / "project"
        project.mkdir()
        relative_files = {source for _, source, _ in release.ARTIFACT_SOURCES}
        relative_files.update({
            "pangrova-metastore/pangrova-metastore-server/Cargo.toml",
            "pangrova-metastore/pangrova-metastore-server/crates/meta-server/Cargo.toml",
            "pangrova-metastore/pangrova-metastore-server/rust-toolchain.toml",
        })
        for relative in sorted(relative_files):
            source = ROOT / relative
            destination = project / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, destination)
        env = {**os.environ, "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z",
               "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z"}
        subprocess.run(["git", "init", "-q"], cwd=project, check=True, env=env)
        subprocess.run(["git", "add", "-A"], cwd=project, check=True, env=env)
        subprocess.run(
            ["git", "-c", "user.name=Release Fixture", "-c", "user.email=fixture@example.invalid",
             "commit", "-q", "-m", "fixture"],
            cwd=project, check=True, env=env,
        )
        cls.project = project
        cls.source = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=project, text=True).strip()
        cls.tree = subprocess.check_output(
            ["git", "rev-parse", "HEAD^{tree}"], cwd=project, text=True
        ).strip()
        cls.epoch = int(subprocess.check_output(
            ["git", "show", "-s", "--format=%ct", "HEAD"], cwd=project, text=True).strip())
        cls.binary = compile_stub(base, "meta-server", "0.0.0")
        cls.bad_binary = compile_stub(base, "meta-server-bad", "9.9.9")
        cls.target = release.host_target()

    @classmethod
    def tearDownClass(cls):
        cls.fixture.cleanup()

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="pangrova-meta-release-test-")
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)

    def assemble(self, name="release", binary=None, source=None):
        output = self.base / name
        result = run_script(
            "package-meta-release.py", "assemble",
            "--project", self.project, "--source", source or self.source,
            "--output", output, "--binary", binary or self.binary, "--target", self.target,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        return output, payload, Path(payload["archive"])

    def sign_fixture(self, archive: Path):
        key = self.base / "release-signing-key"
        if not key.exists():
            subprocess.run(
                ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "s36-release-test", "-f", str(key)],
                check=True, capture_output=True, text=True,
            )
            os.chmod(key, 0o600)
        allowed = self.base / "allowed_signers"
        allowed.write_text("s36-release-test " + (self.base / "release-signing-key.pub").read_text())
        result = run_script("package-meta-release.py", "sign", "--archive", archive, "--key", key)
        self.assertEqual(result.returncode, 0, result.stderr)
        signature = Path(json.loads(result.stdout)["signature"])
        return signature, allowed

    def verify(self, archive: Path, *extra, signed=True, allowed=None, signature=None):
        signer = (allowed, allowed.parent / "allowed_signers", "s36-release-test") if signed else None
        if signed and signature is not None:
            signer = (allowed, allowed.parent / "allowed_signers", "s36-release-test")
        arguments = [
            "verify-meta-release.py", archive, "--source", self.source, "--target", self.target,
        ]
        if not signed:
            arguments.append("--unsigned")
        elif signature is not None:
            arguments += ["--signature", signature]
        if signer and signature is not None:
            arguments += ["--allowed-signers", signer[1], "--signer-identity", signer[2]]
        arguments += list(extra)
        return run_script(*arguments)

    def verify_signed(self, archive: Path, allowed: Path, signature: Path, *extra):
        return run_script(
            "verify-meta-release.py", archive, "--source", self.source, "--target", self.target,
            "--signature", signature, "--allowed-signers", allowed,
            "--signer-identity", "s36-release-test", *extra,
        )

    def rewrite(self, archive: Path, mutate, recompute_manifest=True) -> Path:
        work = Path(tempfile.mkdtemp(dir=self.base))
        root_name = archive.name[:-7]
        with tarfile.open(archive, mode="r:gz") as tar:
            try:
                tar.extractall(work, filter="data")
            except TypeError:
                tar.extractall(work)
        distribution = work / root_name
        mutate(distribution)
        if recompute_manifest:
            (distribution / "SHA256SUMS").write_text(release.files_manifest(distribution))
        rewritten = self.base / f"rewritten-{len(list(self.base.iterdir()))}" / archive.name
        rewritten.parent.mkdir()
        release.create_archive(distribution, rewritten, self.epoch)
        return rewritten

    def test_deterministic_artifact_signed_verification_and_contents(self):
        output1, payload1, archive1 = self.assemble("out-one")
        _, payload2, archive2 = self.assemble("out-two")
        self.assertEqual(sha256(archive1), sha256(archive2), "deterministic packaging must reproduce archive bytes")
        self.assertEqual(payload1["provenance"], payload2["provenance"])
        self.assertEqual(payload1["provenance"]["sourceCommit"], self.source)
        self.assertEqual(payload1["provenance"]["target"], self.target)
        self.assertEqual(payload1["provenance"]["binary"]["version"], "meta-server 0.0.0")
        self.assertEqual(payload1["provenance"]["binary"]["sha256"], sha256(self.binary))
        manifest = (output1 / "SHA256SUMS").read_text()
        self.assertIn(f"{sha256(archive1)}  {archive1.name}", manifest)
        self.assertEqual(archive1.parent, output1)
        sidecar = json.loads((output1 / f"{payload1['root']}.json").read_text())
        self.assertEqual(sidecar, payload1["provenance"])
        with tarfile.open(archive1, mode="r:gz") as tar:
            names = sorted(tar.getnames())
            self.assertIn(f"{payload1['root']}/bin/meta-server", names)
            self.assertIn(f"{payload1['root']}/config/operator-config.schema.json", names)
            self.assertIn(f"{payload1['root']}/config/operator-config.example.json", names)
            self.assertIn(f"{payload1['root']}/config/operator-config.remote.example.json", names)
            self.assertIn(f"{payload1['root']}/README.md", names)
            self.assertIn(f"{payload1['root']}/LICENSE", names)
            self.assertIn(f"{payload1['root']}/NOTICE", names)
            self.assertIn(f"{payload1['root']}/deploy/systemd/pangrova-meta@.service", names)
            self.assertIn(f"{payload1['root']}/deploy/systemd/probe-ready.sh", names)
            self.assertIn(f"{payload1['root']}/release-provenance.json", names)
            self.assertIn(f"{payload1['root']}/SHA256SUMS", names)
            info = tar.getmember(f"{payload1['root']}/bin/meta-server")
            self.assertEqual(info.mode, 0o755)
            self.assertEqual(info.mtime, self.epoch)
            self.assertEqual((info.uid, info.gid), (0, 0))
        unsigned = self.verify(archive1, signed=False)
        self.assertEqual(unsigned.returncode, 0, unsigned.stderr)
        self.assertFalse(json.loads(unsigned.stdout)["signatureVerified"])
        signature, allowed = self.sign_fixture(archive1)
        verified = self.verify_signed(archive1, allowed, signature)
        self.assertEqual(verified.returncode, 0, verified.stderr)
        summary = json.loads(verified.stdout)
        self.assertTrue(summary["signatureVerified"])
        self.assertEqual(summary["signerIdentity"], "s36-release-test")
        self.assertEqual(summary["binarySha256"], sha256(self.binary))
        self.assertEqual(summary["binaryVersion"], "meta-server 0.0.0")
        self.assertEqual(summary["sourceCommit"], self.source)
        # The signature is a real ssh-keygen Ed25519 detached signature.
        self.assertIn("BEGIN SSH SIGNATURE", signature.read_text())
        # No private signing material ever enters the artifact.
        with tarfile.open(archive1, mode="r:gz") as tar:
            for member in tar.getmembers():
                if member.isfile():
                    data = tar.extractfile(member).read()
                    self.assertNotIn(b"PRIVATE KEY", data)

    def test_verification_requires_signature_and_rejects_wrong_expected_identity(self):
        _, _, archive = self.assemble()
        missing = run_script(
            "verify-meta-release.py", archive, "--source", self.source, "--target", self.target,
        )
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("detached signature verification is required", missing.stderr)
        self.assertEqual(self.verify(archive, signed=False).returncode, 0)
        wrong_source = run_script(
            "verify-meta-release.py", archive, "--source", "d" * 40, "--target", self.target, "--unsigned",
        )
        self.assertNotEqual(wrong_source.returncode, 0)
        self.assertIn("differs from expected", wrong_source.stderr)
        wrong_target = run_script(
            "verify-meta-release.py", archive, "--source", self.source, "--target", "x86_64-unknown-linux-gnu"
            if self.target != "x86_64-unknown-linux-gnu" else "aarch64-unknown-linux-gnu", "--unsigned",
        )
        self.assertNotEqual(wrong_target.returncode, 0)
        wrong_digest = self.verify(archive, "--expected-sha256", "0" * 64, signed=False)
        self.assertNotEqual(wrong_digest.returncode, 0)
        self.assertIn("SHA-256", wrong_digest.stderr)
        right_tree = self.verify(archive, "--source-tree", self.tree, signed=False)
        self.assertEqual(right_tree.returncode, 0, right_tree.stderr)
        wrong_tree = self.verify(archive, "--source-tree", "f" * 40, signed=False)
        self.assertNotEqual(wrong_tree.returncode, 0)
        self.assertIn("source tree", wrong_tree.stderr)

    def test_tampered_archive_binary_manifest_and_provenance_rejected(self):
        _, _, archive = self.assemble()
        signature, allowed = self.sign_fixture(archive)
        # Tampered archive bytes break the detached signature.
        tampered_archive = self.base / archive.name
        tampered_archive.write_bytes(archive.read_bytes() + b"tamper")
        bad = self.verify_signed(tampered_archive, allowed, signature)
        self.assertNotEqual(bad.returncode, 0)
        # Replacing the archive with non-gzip bytes fails closed without a traceback.
        not_gzip = self.base / archive.name
        not_gzip.write_bytes(b"not a gzip release archive")
        bad = self.verify(not_gzip, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("not a valid gzip stream", bad.stderr)
        self.assertNotIn("Traceback", bad.stderr)
        # Tampered signature bytes fail verification.
        tampered_signature = self.base / "tampered.sig"
        text = signature.read_text().strip().splitlines()
        payload = text[1] if len(text) > 1 else text[-1]
        text[1] = ("A" if not payload.startswith("A") else "B") + payload[1:]
        tampered_signature.write_text("\n".join(text) + "\n")
        bad = self.verify_signed(archive, allowed, tampered_signature)
        self.assertNotEqual(bad.returncode, 0)
        # Unknown signer key and wrong identity fail closed.
        other_key = self.base / "other-signing-key"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "other", "-f", str(other_key)],
                       check=True, capture_output=True, text=True)
        os.chmod(other_key, 0o600)
        other_allowed = self.base / "other_allowed"
        other_allowed.write_text("s36-release-test " + (self.base / "other-signing-key.pub").read_text())
        self.assertNotEqual(self.verify_signed(archive, other_allowed, signature).returncode, 0)
        self.assertNotEqual(run_script(
            "verify-meta-release.py", archive, "--source", self.source, "--target", self.target,
            "--signature", signature, "--allowed-signers", allowed, "--signer-identity", "wrong-identity",
        ).returncode, 0)
        # Tampered binary without manifest update is rejected by SHA256SUMS.
        def tamper_binary(root: Path):
            binary = root / "bin/meta-server"
            binary.write_bytes(binary.read_bytes() + b"\0")
        binary_tampered = self.rewrite(archive, tamper_binary, recompute_manifest=False)
        bad = self.verify(binary_tampered, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("SHA256SUMS", bad.stderr)
        # Tampered manifest entry is rejected.
        def tamper_manifest(root: Path):
            manifest = root / "SHA256SUMS"
            lines = manifest.read_text().splitlines()
            first = lines[0].split()
            lines[0] = "0" * 64 + "  " + first[1]
            manifest.write_text("\n".join(lines) + "\n")
        manifest_tampered = self.rewrite(archive, tamper_manifest, recompute_manifest=False)
        bad = self.verify(manifest_tampered, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("SHA256SUMS", bad.stderr)
        # Tampered provenance source identity is rejected after manifest recomputation.
        def tamper_provenance(root: Path):
            path = root / "release-provenance.json"
            payload = json.loads(path.read_text())
            payload["sourceCommit"] = "e" * 40
            path.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n")
        provenance_tampered = self.rewrite(archive, tamper_provenance)
        bad = self.verify(provenance_tampered, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("differs from expected", bad.stderr)
        # Malformed or non-object provenance fails closed through the CLI
        # without an unhandled exception traceback.
        def malformed_provenance(root: Path):
            (root / "release-provenance.json").write_text("{not-json")
        malformed = self.rewrite(archive, malformed_provenance)
        bad = self.verify(malformed, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("Invalid release provenance JSON", bad.stderr)
        self.assertNotIn("Traceback", bad.stderr)
        def list_provenance(root: Path):
            (root / "release-provenance.json").write_text("[]\n")
        listed = self.rewrite(archive, list_provenance)
        bad = self.verify(listed, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("must be a JSON object", bad.stderr)
        # Tampered binary identity (wrong --version output) is rejected even
        # when provenance digest/size and SHA256SUMS are recomputed.
        def tamper_binary_identity(root: Path):
            shutil.copyfile(self.bad_binary, root / "bin/meta-server")
            os.chmod(root / "bin/meta-server", 0o755)
            path = root / "release-provenance.json"
            payload = json.loads(path.read_text())
            payload["binary"]["sha256"] = sha256(root / "bin/meta-server")
            payload["binary"]["size"] = (root / "bin/meta-server").stat().st_size
            path.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n")
        identity_tampered = self.rewrite(archive, tamper_binary_identity)
        bad = self.verify(identity_tampered, signed=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("identity", bad.stderr)

    def test_assemble_rejects_wrong_version_dirty_tree_and_bad_source(self):
        wrong = self.base / "wrong"
        result = run_script(
            "package-meta-release.py", "assemble",
            "--project", self.project, "--source", self.source, "--output", wrong,
            "--binary", self.bad_binary, "--target", self.target,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("identity", result.stderr)
        bad_source = self.base / "bad-source"
        result = run_script(
            "package-meta-release.py", "assemble",
            "--project", self.project, "--source", "f" * 40, "--output", bad_source,
            "--binary", self.binary, "--target", self.target,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("differs from release revision", result.stderr)
        dirty = tempfile.TemporaryDirectory(prefix="pangrova-meta-release-dirty-")
        self.addCleanup(dirty.cleanup)
        project = Path(dirty.name) / "project"
        shutil.copytree(self.project, project)
        (project / "pangrova-metastore/pangrova-metastore-server/README.md").write_text("dirty tracked change\n")
        result = run_script(
            "package-meta-release.py", "assemble",
            "--project", project, "--source", self.source, "--output", self.base / "dirty-output",
            "--binary", self.binary, "--target", self.target,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Tracked source changes", result.stderr)
        dirty_untracked = tempfile.TemporaryDirectory(prefix="pangrova-meta-release-untracked-")
        self.addCleanup(dirty_untracked.cleanup)
        project = Path(dirty_untracked.name) / "project"
        shutil.copytree(self.project, project)
        (project / "unexpected-untracked-source.txt").write_text("not committed\n")
        result = run_script(
            "package-meta-release.py", "assemble",
            "--project", project, "--source", self.source, "--output", self.base / "untracked-output",
            "--binary", self.binary, "--target", self.target,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Untracked source files", result.stderr)

    def test_operator_configuration_schema_and_legacy_rejection(self):
        schema_path = self.project / "pangrova-metastore/pangrova-metastore-server/config/operator-config.schema.json"
        schema = release.load_schema(schema_path)
        self.assertIs(schema["additionalProperties"], False)
        for name in ("operator-config.example.json", "operator-config.remote.example.json"):
            config = json.loads((schema_path.parent / name).read_text())
            release.validate_operator_config(schema_path, config)
            self.assertIsNone(release.legacy_violation(config))
            for legacy_key in ("postgres", "postgresql", "jdbc_url", "zookeeper", "zk", "etcd",
                               "recovery_daemon", "java_recovery_daemon", "legacy_pg", "fallback_backend"):
                mutated = copy.deepcopy(config)
                mutated[legacy_key] = {"enabled": True}
                with self.subTest(name=name, legacy_key=legacy_key):
                    self.assertNotEqual(release.legacy_violation(mutated), None)
                    with self.assertRaises(release.ReleaseError):
                        release.validate_operator_config(schema_path, mutated)
            mutated = copy.deepcopy(config)
            mutated["authority"]["postgres"] = {"jdbc_url": "jdbc:postgresql://localhost/meta"}
            self.assertNotEqual(release.legacy_violation(mutated), None)
            mutated = copy.deepcopy(config)
            mutated["groups"][0]["storage"]["jdbc_url"] = "jdbc:postgresql://localhost/meta"
            self.assertNotEqual(release.legacy_violation(mutated), None)
            mutated = copy.deepcopy(config)
            mutated["cluster_incarnation_hex"] = "NOT-HEX"
            with self.assertRaises(release.ReleaseError):
                release.validate_operator_config(schema_path, mutated)
            mutated = copy.deepcopy(config)
            del mutated["host"]["startup_ms"]
            with self.assertRaises(release.ReleaseError):
                release.validate_operator_config(schema_path, mutated)
            mutated = copy.deepcopy(config)
            mutated["unknown_key"] = True
            with self.assertRaises(release.ReleaseError):
                release.validate_operator_config(schema_path, mutated)
        # Legacy service URIs in any configured string are rejected.
        self.assertNotEqual(release.legacy_violation({"provider": {"uri": "postgresql://host/db"}}), None)
        self.assertNotEqual(release.legacy_violation({"provider": {"uri": "jdbc:postgresql://host/db"}}), None)

    def test_signing_rejects_a_tampered_archive_before_creating_a_signature(self):
        _, _, archive = self.assemble()
        tampered = self.base / archive.name
        tampered.write_bytes(archive.read_bytes() + b"tamper")
        key = self.base / "signing-key"
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "s36-sign-tamper", "-f", str(key)],
            check=True, capture_output=True, text=True,
        )
        os.chmod(key, 0o600)
        result = run_script("package-meta-release.py", "sign", "--archive", tampered, "--key", key)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(tampered.with_name(tampered.name + ".sig").exists())

    def test_verified_artifact_config_examples_cannot_contain_legacy_settings(self):
        _, _, archive = self.assemble()
        def legacy_uri(root: Path):
            path = root / "config/operator-config.example.json"
            config = json.loads(path.read_text())
            config["authority"]["backup_provider"]["https_uri"] = "postgresql://legacy.invalid:5432/meta"
            encoded = json.dumps(config, sort_keys=True, indent=2) + "\n"
            path.write_text(encoded)
            provenance = json.loads((root / "release-provenance.json").read_text())
            provenance["configExamples"]["operator-config.example.json"] = hashlib.sha256(
                json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            (root / "release-provenance.json").write_text(
                json.dumps(provenance, sort_keys=True, indent=2) + "\n"
            )
        bad = self.rewrite(archive, legacy_uri)
        result = self.verify(bad, signed=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("legacy", result.stderr)


if __name__ == "__main__":
    unittest.main()
