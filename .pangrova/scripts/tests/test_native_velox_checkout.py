import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SETUP = Path(__file__).resolve().parents[3] / "pangrova-velox/bin/setup-native-build-env.sh"
GIT = shutil.which("git")


class NativeVeloxCheckoutTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.source = self.root / "upstream"
        self.source.mkdir()
        subprocess.run([GIT, "init", "-q", str(self.source)], check=True)
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "user.name", "Fixture")
        (self.source / "source.cc").write_text("// exact fixture source\n")
        self.git("add", "source.cc")
        self.git("commit", "-qm", "pinned")
        self.expected = self.git("rev-parse", "HEAD").strip()
        self.git("tag", "v2026.04.17.00")
        self.work = self.root / "work"
        self.work.mkdir()
        scripts = self.root / "scripts"
        scripts.mkdir()
        self.executable(scripts / "git", """#!/usr/bin/env bash
set -eu
if [[ "${3:-}" == clone ]]; then
  [[ "$1 $2 $3 $4 $5 $6 $7 $8" == '-c http.version=HTTP/1.1 clone --depth 1 --branch v2026.04.17.00 https://github.com/facebookincubator/velox.git' ]]
  dest="$9"
  printf '%s\n' "$dest" >> "$ATTEMPTS"
  if [[ "$(wc -l < "$ATTEMPTS")" -le "$FAILED_TRANSFERS" ]]; then
    mkdir -p "$dest"
    printf 'incomplete' > "$dest/unverified"
    echo 'fatal: early EOF; invalid index-pack output' >&2
    exit 128
  fi
  exec "$REAL_GIT" clone --depth 1 --branch "$7" "$SOURCE" "$dest"
fi
exec "$REAL_GIT" "$@"
""")
        self.executable(scripts / "apply-velox-patches.sh", """#!/usr/bin/env bash
set -eu
[[ "$1" == apply && ! -e "$VELOX_DIR/.git" ]]
[[ "$("$REAL_GIT" -C "$2" rev-parse HEAD)" == "$PINNED_FIXTURE_SHA" ]]
printf 'verified patch contract' > "$2/patched"
""")
        text = SETUP.read_text()
        definitions = []
        for name in ("log", "step", "die", "checkout_dependency", "checkout_velox_source"):
            definition = text.split(f"\n{name}()", 1)[1]
            end = definition.index("\n}\n") + 2 if name.startswith("checkout_") else definition.index("\n")
            definitions.append(f"{name}()" + definition[:end])
        self.environment = {**os.environ, "PATH": f"{scripts}:{os.environ['PATH']}", "REAL_GIT": GIT,
                            "SOURCE": self.source.as_uri(), "ATTEMPTS": str(self.root / "attempts"),
                            "VELOX_DIR": str(self.root / "cache/velox"), "VELOX_REF": "v2026.04.17.00",
                            "PANGROVA_BOOTSTRAP_SCRIPT_DIR": str(scripts), "WORK_DIR": str(self.work),
                            "PINNED_FIXTURE_SHA": self.expected}
        self.command = "set -euo pipefail\n" + "\n".join(definitions) + "\nsleep() { :; }\ncheckout_velox_source"
        self.destination = Path(self.environment["VELOX_DIR"])

    @staticmethod
    def executable(path, body):
        path.write_text(body)
        path.chmod(0o755)

    def git(self, *arguments):
        return subprocess.check_output([GIT, "-C", str(self.source), *arguments], text=True)

    def run_checkout(self, failures):
        return subprocess.run(["bash", "-c", self.command], text=True, capture_output=True,
                              env={**self.environment, "FAILED_TRANSFERS": str(failures)})

    def attempts(self):
        return Path(self.environment["ATTEMPTS"]).read_text().splitlines()

    def restore_deps(self):
        (self.destination / "deps-install").mkdir(parents=True)
        receipt = self.destination / "deps-install/provenance"
        receipt.write_bytes(b"previous verified dependencies")
        return receipt

    def test_restored_dependencies_survive_transient_clone_failure(self):
        receipt = self.restore_deps()
        result = self.run_checkout(1)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(set(self.attempts())), 2)
        self.assertTrue((self.destination / "patched").is_file())
        self.assertTrue((self.destination / ".git").is_dir())
        self.assertFalse((self.destination / "unverified").exists())
        self.assertEqual(receipt.read_bytes(), b"previous verified dependencies")

    def test_fresh_checkout_recovers_on_third_attempt(self):
        result = self.run_checkout(2)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(set(self.attempts())), 3)
        self.assertTrue((self.destination / "patched").is_file())

    def test_exhausted_attempts_do_not_publish_into_cache(self):
        receipt = self.restore_deps()
        result = self.run_checkout(3)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(len(set(self.attempts())), 3)
        self.assertEqual(list(self.destination.iterdir()), [receipt.parent])
        self.assertEqual(receipt.read_bytes(), b"previous verified dependencies")

    def test_moved_tag_is_not_retried_or_published(self):
        receipt = self.restore_deps()
        self.git("commit", "--allow-empty", "-qm", "moved tag")
        self.git("tag", "-f", "v2026.04.17.00")
        result = self.run_checkout(0)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("did not match the reviewed patch contract", result.stderr)
        self.assertEqual(len(self.attempts()), 1)
        self.assertEqual(list(self.destination.iterdir()), [receipt.parent])
        self.assertEqual(receipt.read_bytes(), b"previous verified dependencies")


if __name__ == "__main__":
    unittest.main()
