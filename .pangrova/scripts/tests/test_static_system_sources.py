"""Exercise exact source staging and extraction without contacting an archive."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[3] / "deploy/docker/prepare-static-system-sources.sh"


@unittest.skipUnless(shutil.which("dpkg-source"), "dpkg-source not available (Linux-only tool)")
class StaticSystemSourcesTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.cache = self.root / "cache"
        self.request_log = self.root / "requests"
        self.fixture = self.root / "fixture-1.0"
        debian = self.fixture / "debian"
        (debian / "source").mkdir(parents=True)
        (debian / "source/format").write_text("3.0 (native)\n")
        (debian / "changelog").write_text(
            "fixture (1.0) unstable; urgency=medium\n\n  * Test archive.\n\n"
            " -- Test <test@example.invalid>  Thu, 01 Jan 2026 00:00:00 +0000\n"
        )
        (debian / "control").write_text(
            "Source: fixture\nSection: devel\nPriority: optional\n"
            "Maintainer: Test <test@example.invalid>\nStandards-Version: 4.6.0\n\n"
            "Package: fixture\nArchitecture: all\nDescription: test source\n"
        )
        (self.fixture / "payload.txt").write_text("verified source bytes\n")
        subprocess.run(["dpkg-source", "-b", str(self.fixture)], cwd=self.root,
                       check=True, capture_output=True)
        self.write_command("chown", "#!/bin/sh\nexit 0\n")
        self.write_command("dpkg-query", """#!/usr/bin/env bash
printf '%s' "${INSTALLED_SOURCE:-fixture=1.0}"
""")
        self.write_command("apt-get", """#!/usr/bin/env bash
set -eu
printf '%s\\n' "$*" >> "$REQUEST_LOG"
[[ "$*" == "source --download-only --only-source fixture=1.0" ]] || exit 98
case "${DOWNLOAD_RESULT:-ok}" in
  missing) exit 100 ;;
  empty) exit 0 ;;
  ok) cp "$FIXTURE_ROOT"/fixture_1.0.dsc "$FIXTURE_ROOT"/fixture_1.0.tar.xz . ;;
esac
""")

    def write_command(self, name, source):
        path = self.bin / name
        path.write_text(source)
        path.chmod(0o700)

    def call(self, function, *arguments, **extra):
        env = {**os.environ, "PATH": str(self.bin) + os.pathsep + os.environ["PATH"],
               "REQUEST_LOG": str(self.request_log), "FIXTURE_ROOT": str(self.root),
               **extra}
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-c",
             'source "$1"; shift; "$@"', "static-test", str(SCRIPT), function,
             *map(str, arguments)], env=env, cwd=self.root, capture_output=True,
            text=True, timeout=30)

    def prepare(self, **extra):
        self.cache.mkdir()
        return self.call("download_source_archive", "libevent-dev", self.cache, **extra)

    def extract(self, **extra):
        # This is deliberately called via command substitution, matching the
        # production script and exercising the original swallowed-error path.
        self.destination = self.root / "extracted"
        return self.call("extract_static_system_source", "libevent-dev", self.cache,
                         self.destination, **extra)

    def test_exact_staged_source_extracts_offline(self):
        self.assertEqual(self.prepare().returncode, 0)
        result = self.extract(DOWNLOAD_RESULT="missing")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(Path(result.stdout.strip()), self.destination)
        self.assertEqual((self.destination / "payload.txt").read_text(), "verified source bytes\n")
        self.assertEqual(self.request_log.read_text().splitlines(),
                         ["source --download-only --only-source fixture=1.0"])

    def test_missing_source_is_original_failure(self):
        result = self.prepare(DOWNLOAD_RESULT="missing")
        self.assertEqual(result.returncode, 100)
        self.assertFalse((self.cache / "libevent-dev/source-reference").exists())

    def test_empty_success_cannot_publish_a_source_reference(self):
        result = self.prepare(DOWNLOAD_RESULT="empty")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Expected one exact source descriptor", result.stderr)
        self.assertFalse((self.cache / "libevent-dev/source-reference").exists())

    def test_stale_binary_identity_rejected_before_extraction(self):
        self.assertEqual(self.prepare().returncode, 0)
        result = self.extract(INSTALLED_SOURCE="fixture=1.1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Staged source identity differs", result.stderr)
        self.assertFalse(self.destination.exists())
        self.assertEqual(len(self.request_log.read_text().splitlines()), 1)

    def test_changed_archive_fails_checksum_before_extraction(self):
        self.assertEqual(self.prepare().returncode, 0)
        (self.cache / "libevent-dev/fixture_1.0.tar.xz").write_bytes(b"changed")
        result = self.extract()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.destination.exists())

    def test_source_failure_inside_command_substitution_preserves_status(self):
        self.cache.mkdir()
        result = self.call("download_source_archive", "libevent-dev", self.cache,
                           DOWNLOAD_RESULT="missing")
        self.assertEqual(result.returncode, 100)
        # Re-run the exact failure-producing helper in subshell assignment.
        other = self.root / "other"
        other.mkdir()
        env = {**os.environ, "PATH": str(self.bin) + os.pathsep + os.environ["PATH"],
               "REQUEST_LOG": str(self.request_log), "FIXTURE_ROOT": str(self.root),
               "DOWNLOAD_RESULT": "missing"}
        child = subprocess.run(
            ["bash", "-c", 'source "$1"; value=$(download_source_archive libevent-dev "$2"); '
                           'printf "%s" "$value"', "assignment", str(SCRIPT), str(other)],
            env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(child.returncode, 100)
        self.assertEqual(child.stdout, "")


if __name__ == "__main__":
    unittest.main()
