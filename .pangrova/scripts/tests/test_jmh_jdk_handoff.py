"""Exercise the exact producer JDK archive handoff, with tiny local fixtures."""
import importlib.util
import io
import json
import os
import tarfile
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "pangrova-testing/pangrova-testing-benchmark/scripts/seal-jmh-jdk.py"
spec = importlib.util.spec_from_file_location("jdk", SCRIPT)
jdk = importlib.util.module_from_spec(spec)
spec.loader.exec_module(jdk)


class JmhJdkHandoffTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.java = self.root / "source"
        for name in jdk.JDK_FILES:
            path = self.java / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("original " + name)
        (self.java / "bin/java").chmod(0o755)
        (self.java / "bin/java-link").symlink_to("java")
        self.archive = self.root / "pinned.tar.gz"
        with tarfile.open(self.archive, "w:gz") as stream:
            stream.add(self.java, arcname=jdk.PINNED_ROOT)
        self.hash = jdk.digest(self.archive)
        self.campaign = self.root / "campaign.json"
        self.campaign.write_text(json.dumps({"schema": 1, "run_id": "9", "run_attempt": "1",
                                             "candidate_sha": "a" * 40, "jdk": jdk.jdk_identity(self.java)}))
        self.context = jdk.campaign_context(self.campaign, "9", "1", "a" * 40)
        self.bundle = self.root / "bundle"
        self.dest = self.root / "new"

    def test_exact_archive_is_transported_without_recompress_or_network_lookup(self):
        jdk.seal(self.java, self.bundle, self.context, self.archive, self.hash)
        self.assertEqual(jdk.digest(self.bundle / "jdk.tar.gz"), self.hash)
        root = jdk.restore(self.bundle, self.dest, self.context, self.hash)
        self.assertEqual(root, self.dest / jdk.PINNED_ROOT)
        self.assertTrue(os.access(root / "bin/java", os.X_OK))
        self.assertEqual(jdk.jdk_identity(root), self.context["jdk"])
        self.assertTrue((root / "bin/java-link").is_symlink())

    def test_default_pinned_sha_rejects_unqualified_archive(self):
        with self.assertRaisesRegex(ValueError, "pinned official"):
            jdk.seal(self.java, self.bundle, self.context, self.archive)
        self.assertFalse(self.bundle.exists())

    def test_campaign_or_archive_mismatch_fails_before_restore(self):
        jdk.seal(self.java, self.bundle, self.context, self.archive, self.hash)
        with self.assertRaisesRegex(ValueError, "archive or campaign"):
            jdk.restore(self.bundle, self.dest, dict(self.context, run="10"), self.hash)
        self.assertFalse(self.dest.exists())
        with (self.bundle / "jdk.tar.gz").open("ab") as stream:
            stream.write(b"tampered")
        with self.assertRaisesRegex(ValueError, "archive or campaign"):
            jdk.restore(self.bundle, self.dest, self.context, self.hash)
        self.assertFalse(self.dest.exists())

    def test_changed_producer_runtime_or_wrong_current_run_fails(self):
        (self.java / "lib/modules").write_text("different bytes")
        with self.assertRaisesRegex(ValueError, "differs from original campaign"):
            jdk.seal(self.java, self.bundle, self.context, self.archive, self.hash)
        with self.assertRaisesRegex(ValueError, "Wrong original"):
            jdk.campaign_context(self.campaign, "9", "2", "a" * 40)

    def test_unsafe_or_duplicate_archive_entries_never_escape(self):
        for bad_name, kind in ((jdk.PINNED_ROOT + "/../evil", "file"),
                               ("/absolute", "file"), (jdk.PINNED_ROOT + "/outside", "link"),
                               (jdk.PINNED_ROOT + "/duplicate", "duplicate")):
            with self.subTest(bad_name=bad_name, kind=kind), tempfile.TemporaryDirectory() as work:
                path = Path(work) / "bad.tar.gz"
                with tarfile.open(path, "w:gz") as stream:
                    member = tarfile.TarInfo(bad_name)
                    if kind == "link":
                        member.type = tarfile.SYMTYPE
                        member.linkname = "../../outside"
                        stream.addfile(member)
                    else:
                        member.size = 1
                        stream.addfile(member, io.BytesIO(b"x"))
                        if kind == "duplicate":
                            stream.addfile(member, io.BytesIO(b"x"))
                with self.assertRaises((ValueError, tarfile.FilterError)):
                    jdk.extract(path, Path(work) / "out")
                self.assertFalse((Path(work) / "evil").exists())
                self.assertFalse((Path(work) / "outside").exists())
