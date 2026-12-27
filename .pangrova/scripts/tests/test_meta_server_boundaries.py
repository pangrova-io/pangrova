"""Check the MetaServer build graph and source ownership without building Rust."""
from itertools import chain
from pathlib import Path
import re
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[3]
SERVER = ROOT / "pangrova-metastore" / "pangrova-metastore-server"
CRATES = SERVER / "crates"
SHARED_TESTS = CRATES / "testing"

# Allowed edges, not required edges. Removing an unused dependency is always safe.
ALLOWED = {
    "meta-common": set(),
    "meta-capability-contract": {"meta-common"},
    "meta-protocol": {"meta-common", "meta-capability-contract"},
    "meta-storage": {"meta-common"},
    "meta-state-machine": {"meta-common", "meta-protocol", "meta-storage", "meta-capability-contract"},
    "meta-raft": {"meta-common", "meta-protocol", "meta-storage", "meta-state-machine"},
    "meta-client": {"meta-common", "meta-protocol", "meta-raft"},
    "meta-service": {"meta-common", "meta-protocol", "meta-raft", "meta-client"},
    "meta-server": {"meta-common", "meta-protocol", "meta-storage", "meta-raft", "meta-service", "meta-client"},
    "meta-qualification": {"meta-common", "meta-protocol", "meta-storage", "meta-state-machine", "meta-raft", "meta-service", "meta-server", "meta-client", "meta-capability-contract"},
}


def manifest(root):
    return tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))


def declarations(package):
    for section in [package, *package.get("target", {}).values()]:
        for kind in ("dependencies", "build-dependencies", "dev-dependencies"):
            yield from section.get(kind, {}).items()


class MetaServerBoundariesTest(unittest.TestCase):
    def test_workspace_and_local_dependencies_follow_capability_ownership(self):
        workspace = manifest(SERVER)["workspace"]
        members = {SERVER / name for name in workspace["members"]}
        self.assertEqual(members, {CRATES / name for name in ALLOWED})
        self.assertEqual(members, {p.parent for p in CRATES.glob("*/Cargo.toml")})
        for root in sorted(members):
            package = manifest(root)
            self.assertEqual(package["package"]["name"], root.name)
            for alias, spec in declarations(package):
                if not isinstance(spec, dict):
                    spec = {"version": spec}
                base = root
                if spec.get("workspace"):
                    spec = workspace["dependencies"][alias]
                    base = SERVER
                    if isinstance(spec, str):
                        spec = {"version": spec}
                name = spec.get("package", alias)
                if name in ALLOWED or "path" in spec:
                    with self.subTest(owner=root.name, dependency=alias):
                        self.assertIn(name, ALLOWED[root.name])
                        self.assertIn("path", spec)
                        self.assertEqual((base / spec["path"]).resolve(), CRATES / name)

    def test_rust_sources_have_one_owner(self):
        # Shared scenario code belongs to crates/testing. Generated OUT_DIR
        # bindings and immutable cross-language test data are not Rust sources.
        literal_source = re.compile(r'(?:#\[path\s*=\s*|include!\(\s*)"([^"]+\.rs)"')
        for root in [*(CRATES / name for name in ALLOWED), SHARED_TESTS]:
            sources = chain(root.glob("*.rs"), (root / "src").rglob("*.rs"),
                            (root / "tests").rglob("*.rs"))
            for source in sources:
                with self.subTest(source=source.relative_to(SERVER)):
                    self.assertRegex(source.stem, r"^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$")
                    text = source.read_text(encoding="utf-8")
                    for path in literal_source.findall(text):
                        target = (source.parent / path).resolve()
                        self.assertTrue(target.is_file(), path)
                        self.assertTrue(
                            target.is_relative_to(root) or target.is_relative_to(SHARED_TESTS),
                            f"{source} imports another crate's source file {path}",
                        )

    def test_callers_use_the_domain_entry_points(self):
        # These domains export selected types and functions. Public child
        # modules would allow the host to bind implementation details again.
        for entry in (
            "meta-raft/src/replica.rs",
            "meta-raft/src/log_store.rs",
            "meta-service/src/peer.rs",
            "meta-service/src/registry.rs",
            "meta-service/src/backup.rs",
            "meta-service/src/transport.rs",
            "meta-server/src/authority.rs",
            "meta-state-machine/src/execution.rs",
        ):
            with self.subTest(entry=entry):
                text = (CRATES / entry).read_text(encoding="utf-8")
                self.assertNotRegex(text, r"(?m)^\s*pub\s+mod\s+\w+")
                self.assertNotRegex(text, r"(?m)^\s*pub\s+use\s+[^;]*::\*")
