"""Verify the actual SDK archive cohort through the production CMake admission gate."""

import argparse
import hashlib
import json
from contextlib import contextmanager
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
OPTIONS = None


class CanonicalFunctionProvenanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory(prefix="pangrova-velox-input-")
        cls.addClassCleanup(scratch.cleanup)
        cls.patch = Path(scratch.name) / "sdk.patch"
        subprocess.run([OPTIONS.python, str(ROOT / "bin/materialize-velox-patch.py"), str(cls.patch)],
                       capture_output=True, text=True, check=True, timeout=60)

    def test_invalid_series_is_rejected_before_publication(self):
        for fault in ("missing", "extra", "linked", "corrupt", "reordered", "duplicate", "omitted", "wrong-base"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                patches = root / "patches"
                patches.mkdir()
                for file in (ROOT / "patches").glob("velox-runtime*"):
                    shutil.copyfile(file, patches / file.name)
                script = root / "bin/materialize-velox-patch.py"
                script.parent.mkdir()
                shutil.copyfile(ROOT / "bin" / script.name, script)
                manifest = patches / "velox-runtime.json"
                spec = json.loads(manifest.read_bytes())
                parts = spec["parts"]
                first = patches / f"velox-runtime-{parts[0]['id']}.patch"
                if fault == "missing":
                    first.unlink()
                elif fault == "extra":
                    shutil.copyfile(first, patches / "velox-runtime-unknown.patch")
                elif fault == "linked":
                    first.unlink()
                    first.symlink_to(ROOT / "patches" / first.name)
                elif fault == "corrupt":
                    first.write_bytes(first.read_bytes() + b"\n")
                elif fault == "reordered":
                    parts[0], parts[1] = parts[1], parts[0]
                elif fault == "duplicate":
                    parts.append(parts[0])
                elif fault == "omitted":
                    parts.pop()
                else:
                    spec["commit"] = "0" * 40
                # Even a re-pinned manifest cannot silently change the reviewed SDK input.
                manifest.write_text(json.dumps(spec), encoding="utf-8")
                digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
                pin = "VELOX_RUNTIME_MANIFEST_SHA256="
                versions = (ROOT / "dependency-versions.txt").read_text(encoding="utf-8")
                (root / "dependency-versions.txt").write_text(
                    re.sub(pin + "[0-9a-f]{64}", pin + digest, versions), encoding="utf-8")
                output = root / "sdk.patch"
                output.write_bytes(b"existing")
                result = subprocess.run([OPTIONS.python, str(script), str(output)], capture_output=True, timeout=60)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(output.read_bytes(), b"existing")

    @contextmanager
    def source_checkout(self):
        """Use real pinned Git objects, checking out only the patch's owned files."""
        patch = self.patch.read_text(encoding="utf-8")
        paths = re.findall(r"^\+\+\+ b/(.+)$", patch, re.MULTILINE)
        self.assertTrue(paths)
        with tempfile.TemporaryDirectory(prefix="pangrova-source-patch-") as directory:
            source = Path(directory) / "sdk"
            subprocess.run(["git", "clone", "--shared", "--no-checkout", str(OPTIONS.source), str(source)],
                           capture_output=True, text=True, check=True, timeout=60)
            subprocess.run(["git", "-C", str(source), "sparse-checkout", "set", "--no-cone", "--stdin"],
                           input="".join(f"/{path}\n" for path in paths),
                           capture_output=True, text=True, check=True, timeout=60)
            subprocess.run(["git", "-C", str(source), "checkout", "--detach"],
                           capture_output=True, text=True, check=True, timeout=60)
            yield source

    @staticmethod
    def source_action(source, action):
        return subprocess.run(["bash", str(ROOT / "bin/apply-velox-patches.sh"), action, str(source)],
                              capture_output=True, text=True, timeout=60)

    def test_full_patch_applies_to_actual_pinned_source(self):
        with self.source_checkout() as source:
            applied = self.source_action(source, "apply")
            self.assertEqual(applied.returncode, 0, applied.stdout + applied.stderr)
            verified = self.source_action(source, "verify")
            self.assertEqual(verified.returncode, 0, verified.stdout + verified.stderr)

    def test_reviewed_checkpoints_upgrade_to_the_same_source(self):
        with self.source_checkout() as source:
            script = (ROOT / "bin/apply-velox-patches.sh").read_text(encoding="utf-8")
            for name in ("base", "patched", "prior", "previous", "before_s3_stats", "before_registry_ordering"):
                with self.subTest(checkpoint=name):
                    if name in ("prior", "previous"):
                        marker = f"PANGROVA_{name.upper()}_UPGRADE"
                        upgrade = re.search(rf"cat <<'{marker}'\n(.*?)\n{marker}", script, re.DOTALL)
                        self.assertIsNotNone(upgrade)
                        subprocess.run(["git", "-C", str(source), "apply", "--unidiff-zero", "--reverse", "-"],
                                       input=upgrade.group(1) + "\n", capture_output=True,
                                       text=True, check=True, timeout=60)
                    if name not in ("base", "patched"):
                        marker = "PANGROVA_REGISTRY_ORDERING_UPGRADE"
                        upgrade = re.search(rf"cat <<'{marker}'\n(.*?)\n{marker}", script, re.DOTALL)
                        self.assertIsNotNone(upgrade)
                        subprocess.run(["git", "-C", str(source), "apply", "--unidiff-zero", "--reverse", "-"],
                                       input=upgrade.group(1) + "\n", capture_output=True, text=True, check=True, timeout=60)
                    if name not in ("base", "patched", "before_registry_ordering"):
                        subprocess.run(
                            ["git", "-C", str(source), "apply", "--unidiff-zero", "--reverse",
                             "--include=velox/connectors/hive/storage_adapters/s3fs/*", str(self.patch)],
                            capture_output=True, text=True, check=True, timeout=60)
                    for action in ("apply", "verify"):
                        result = self.source_action(source, action)
                        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_executable_mode_drift_is_rejected(self):
        with self.source_checkout() as source:
            (source / "scripts/setup-macos.sh").chmod(0o644)
            rejected = self.source_action(source, "apply")
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("unreviewed drift", rejected.stderr)

    def test_unreviewed_source_drift_is_rejected(self):
        with self.source_checkout() as source:
            applied = self.source_action(source, "apply")
            self.assertEqual(applied.returncode, 0, applied.stdout + applied.stderr)
            with (source / "velox/vector/arrow/Bridge.cpp").open("a", encoding="utf-8") as output:
                output.write("\n// Deliberate source drift outside the reviewed patch.\n")
            rejected = self.source_action(source, "apply")
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("unreviewed drift", rejected.stderr)

    def configure(self, change=None, corrupt_header=False):
        with tempfile.TemporaryDirectory(prefix="pangrova-function-provenance-") as directory:
            root = Path(directory)
            archive = root / "libvelox.a"
            archive.symlink_to(OPTIONS.archive.resolve(strict=True))
            proof = Path(str(OPTIONS.archive) + ".pangrova-provenance").read_text(encoding="utf-8")
            if change is not None:
                proof = change(proof)
            Path(str(archive) + ".pangrova-provenance").write_text(proof, encoding="utf-8")
            include = OPTIONS.include
            if corrupt_header:
                include = root / "include"
                patch = self.patch.read_text(encoding="utf-8")
                headers = re.findall(r"^\+\+\+ b/(.*\.h)$", patch, re.MULTILINE)
                self.assertTrue(headers, "Actual SDK patch declares no selected public headers")
                for header in headers:
                    destination = include / header
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(OPTIONS.include / header, destination)
                with (include / headers[0]).open("a", encoding="utf-8") as output:
                    output.write("\n// Deliberately mismatched selected header.\n")
            project = root / "project"
            project.mkdir()
            (project / "CMakeLists.txt").write_text(
                "cmake_minimum_required(VERSION 3.20)\n"
                "project(FunctionArchiveAdmission NONE)\n"
                f'include("{ROOT / "cmake/PangrovaFunctionProvenance.cmake"}")\n'
                f'pangrova_verify_function_provenance("{OPTIONS.source}" "{include}" "{archive}")\n',
                encoding="utf-8")
            return subprocess.run([OPTIONS.cmake, "-S", str(project), "-B", str(root / "build"),
                                   f"-DPython3_EXECUTABLE={OPTIONS.python}"],
                                  capture_output=True, text=True, timeout=60)

    def assert_rejected(self, change, diagnostic):
        result = self.configure(change)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(diagnostic, result.stdout + result.stderr)

    def test_actual_rebuilt_archive_and_input_cohort_is_accepted(self):
        result = self.configure()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_legacy_three_line_proof_is_rejected(self):
        self.assert_rejected(lambda proof: "\n".join(
            proof.splitlines()[index] for index in (1, 2, 4)) + "\n", "Malformed registration archive provenance")

    def test_different_generator_input_identity_is_rejected(self):
        self.assert_rejected(lambda proof: self.replace_line(proof, 3),
                             "Registration source/patch/generation/archive provenance differs")

    def test_different_sdk_patch_identity_is_rejected(self):
        self.assert_rejected(lambda proof: self.replace_line(proof, 2),
                             "Registration source/patch/generation/archive provenance differs")

    def test_different_archive_identity_is_rejected(self):
        self.assert_rejected(lambda proof: self.replace_line(proof, 4),
                             "Registration source/patch/generation/archive provenance differs")

    def test_extra_provenance_line_is_rejected(self):
        self.assert_rejected(lambda proof: proof + "extra\n", "Malformed registration archive provenance")

    def test_selected_public_header_drift_is_rejected(self):
        result = self.configure(corrupt_header=True)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Selected registration header differs from rebuilt source", result.stdout + result.stderr)

    @staticmethod
    def replace_line(proof, index):
        lines = proof.splitlines()
        lines[index] = "0" * 64 if lines[index] != "0" * 64 else "1" * 64
        return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cmake", required=True)
    parser.add_argument("--python", required=True)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--include", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    OPTIONS, remaining = parser.parse_known_args()
    unittest.main(argv=[__file__, *remaining])
