#!/usr/bin/env python3
"""Synthetic signature/parser negatives only; never production retirement proof."""
import hashlib
import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

SCRIPT = Path(__file__).with_name("verify-retirement-evidence.py")
SPEC = importlib.util.spec_from_file_location("retirement_evidence", SCRIPT)
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class RetirementEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="s43-controlled-fixture-")
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.evidence = self.root / "evidence"
        self.evidence.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "S43 Fixture")
        self.git("config", "user.email", "s43@example.invalid")
        (self.repo / "pom.xml").write_text(
            '<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>'
            '<groupId>fixture</groupId><artifactId>fixture</artifactId><version>1</version></project>')
        self.git("add", "pom.xml")
        self.git("commit", "-qm", "fixture")
        self.commit = self.git("rev-parse", "HEAD").strip()
        self.inv = VERIFIER.inventory(self.repo, self.commit)
        self.private = Ed25519PrivateKey.generate()
        public = self.private.public_key()
        self.key = self.root / "operator.pem"
        self.key.write_bytes(public.public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
        self.pin = hashlib.sha256(public.public_bytes(Encoding.Raw, PublicFormat.Raw)).hexdigest()
        self.manifest_path = self.root / "manifest.json"
        self.signature = self.root / "manifest.sig"
        self.manifest = {"schema": VERIFIER.SCHEMA, "policy_sha256": VERIFIER.POLICY_SHA256,
                         "source_commit": self.commit, "source_tree": self.inv["source_tree"],
                         "inventory_sha256": self.inv["inventory_sha256"],
                         "summary": dict.fromkeys(VERIFIER.COUNTS, 0), "evidence": {}}
        for name in sorted(VERIFIER.EVIDENCE):
            data = ("SYNTHETIC TEST ONLY: " + name).encode()
            file = self.evidence / name
            file.write_bytes(data)
            self.manifest["evidence"][name] = {"path": name, "bytes": len(data),
                                                "sha256": hashlib.sha256(data).hexdigest()}

    def tearDown(self):
        self.temp.cleanup()

    def git(self, *args):
        return subprocess.run(["git", "-C", str(self.repo), *args], capture_output=True,
                              check=True, text=True).stdout

    def sign(self, raw=None):
        raw = VERIFIER.canonical(self.manifest) if raw is None else raw
        self.manifest_path.write_bytes(raw)
        self.signature.write_bytes(self.private.sign(raw))

    def verify(self):
        return VERIFIER.verify_evidence(self.inv, self.manifest_path, self.signature, self.key,
                                        self.pin, self.evidence)

    def test_complete_synthetic_manifest_is_review_only(self):
        self.sign()
        self.assertEqual(VERIFIER.digest(self.manifest_path.read_bytes()), self.verify())
        run = subprocess.run(["python", str(SCRIPT), "verify", "--repo", str(self.repo),
                              "--commit", self.commit, "--manifest", str(self.manifest_path),
                              "--signature", str(self.signature), "--operator-key", str(self.key),
                              "--operator-key-sha256", self.pin, "--evidence-dir", str(self.evidence)],
                             capture_output=True, text=True, check=True)
        self.assertEqual("REVIEW_REQUIRED", json.loads(run.stdout)["status"])

    def test_missing_or_broken_proof_not_ready(self):
        self.manifest["evidence"].pop("restore_rehearsal")
        self.sign()
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()
        self.manifest["summary"]["unheld_unknowns"] = 1
        self.sign()
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()

    def test_wrong_signer_source_and_duplicate_json_denied(self):
        self.sign()
        with self.assertRaises(VERIFIER.EvidenceError):
            VERIFIER.verify_evidence(self.inv, self.manifest_path, self.signature, self.key,
                                     "f" * 64, self.evidence)
        self.manifest["source_commit"] = "e" * 40
        self.sign()
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()
        self.manifest["source_commit"] = self.commit
        raw = VERIFIER.canonical(self.manifest).replace(b'{"evidence":', b'{"schema":"bad","evidence":', 1)
        self.sign(raw)
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()

    def test_changed_bytes_and_symbolic_artifact_denied(self):
        self.sign()
        (self.evidence / "restore_rehearsal").write_bytes(b"changed")
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()
        path = self.evidence / "restore_rehearsal"
        path.unlink()  # Only synthetic fixture; the verifier has no delete code.
        path.symlink_to(self.evidence / "final_snapshot")
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()

    def test_hardlink_and_parent_symlink_deny(self):
        old = self.evidence / "restore_rehearsal"
        old.unlink()  # Synthetic fixture only.
        original = self.evidence / "final_snapshot"
        import os
        os.link(original, old)
        prior = self.manifest["evidence"]["final_snapshot"]
        self.manifest["evidence"]["restore_rehearsal"] = {**prior, "path": "restore_rehearsal"}
        self.sign()
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()
        old.unlink()
        old.symlink_to(original)
        (self.evidence / "alias").symlink_to(self.evidence, target_is_directory=True)
        self.manifest["evidence"]["restore_rehearsal"] = {**prior, "path": "alias/final_snapshot"}
        self.sign()
        with self.assertRaises(VERIFIER.EvidenceError):
            self.verify()

    def test_raw_scope_classification_and_profiles(self):
        (self.repo / "pom.xml").write_text(
            '<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>'
            '<artifactId>pangrova-server-coordinator</artifactId><dependencies>'
            '<dependency><artifactId>pangrova-metastore-query-postgresql</artifactId></dependency>'
            '<dependency><artifactId>testcontainers-postgresql</artifactId><scope>test</scope></dependency>'
            '</dependencies><profiles><profile><id>legacy</id><dependencies>'
            '<dependency><artifactId>pangrova-coordination-zookeeper</artifactId><scope>runtime</scope></dependency>'
            '</dependencies></profile></profiles></project>')
        self.git("add", "pom.xml")
        self.git("commit", "-qm", "legacy fixture")
        inv = VERIFIER.inventory(self.repo, self.git("rev-parse", "HEAD").strip())
        edges = inv["raw_dependency_edges"]
        self.assertEqual(2, sum(x["disposition"] == "LEGACY_RUNTIME_BLOCKER" for x in edges))
        self.assertEqual(1, sum(x["disposition"] == "OFFLINE_ORACLE_REVIEW" for x in edges))
        self.assertIn("profile:legacy", [x["location"] for x in edges])
        self.assertEqual("EXTERNAL_CATALOG_OWNER_REVIEW",
                         VERIFIER.disposition("pangrova-connector-iceberg", "postgresql", "compile"))


if __name__ == "__main__":
    unittest.main()
