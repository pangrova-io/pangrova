"""Verify the namespace resource-wiring harness without contacting Kubernetes."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "deploy/helm/pangrova/tests/test-namespace-isolation.sh"

# Intentionally model only resource command results, not a live Kubernetes API or
# network policy enforcement. The actual rendering is a separate Helm check.
KUBECTL_STUB = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
assert args[:2] == ["--context", "fixture-context"], args
args = args[2:]
with open(os.environ["TRACE"], "a") as trace:
    trace.write(json.dumps(["kubectl", *args]) + "\\n")
state = Path(os.environ["STATE"])
mode = os.environ["MODE"]
if args[:2] == ["create", "-f"]:
    manifest = sys.stdin.read()
    control = next(line.strip().split(": ", 1)[1] for line in manifest.splitlines()
                   if line.startswith("  name: "))
    marker = next(line.strip().split(": ", 1)[1] for line in manifest.splitlines()
                  if line.startswith("    pangrova-test-run: "))
    state.write_text(json.dumps({"control": control, "marker": marker}))
elif args[:2] == ["get", "namespace"] and "--ignore-not-found" in args:
    if mode == "collision":
        print("namespace/" + args[2])
    elif mode == "tenant-leftover" and state.exists():
        print("namespace/" + args[2])
elif args[:2] == ["get", "namespace"] and any("pangrova-test-run" in arg for arg in args):
    print("foreign-marker" if mode == "foreign" else json.loads(state.read_text())["marker"])
elif args[:2] == ["get", "namespace"] and any("release-name" in arg for arg in args):
    control = json.loads(state.read_text())["control"]
    print("foreign-release" if mode == "foreign-tenant" else f"{control}|{control}")
elif args[0] == "get":
    kind, name = args[1:3]
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    field = args[-1] if "-o" in args else ""
    if kind == "namespace" and "metadata.labels.tenant" in field:
        print("tenant-alpha")
    elif kind == "resourcequota":
        if "requests\\\\.cpu" in field:
            print("4" if name == "tenant-alpha-quota" else "2")
        elif "requests\\\\.memory" in field:
            print("8Gi")
        elif "hard.pods" in field:
            print("10")
    elif kind in {"networkpolicy", "limitrange"}:
        print("Ingress Egress" if "policyTypes" in field else name)
    elif kind == "hpa":
        if "maxReplicas" in field:
            print("5" if ns.endswith("-alpha") else "3")
        elif "metrics" in field:
            print("cpu memory")
    elif kind == "statefulset":
        if "spec.replicas" in field:
            print("1")
        elif "metadata.labels.tenant" in field:
            print("tenant-alpha")
        elif "PANGROVA_COORDINATOR_URL" in field:
            control = json.loads(state.read_text())["control"]
            print(f"http://pangrova-coordinator-bootstrap.{control}.svc.cluster.local:8080")
        else:
            raise AssertionError(field)
elif args[:2] == ["delete", "namespace"]:
    assert args[2] == json.loads(state.read_text())["control"]
else:
    raise AssertionError(args)
"""

HELM_STUB = """#!/usr/bin/env python3
import json
import os
import sys

args = sys.argv[1:]
with open(os.environ["TRACE"], "a") as trace:
    trace.write(json.dumps(["helm", *args]) + "\\n")
if args[0] == "template":
    print("kind: ConfigMap")
    sys.exit(0)
assert args[:2] == ["--kube-context", "fixture-context"], args
if args[2] == "install" and os.environ["MODE"] == "failed-install":
    sys.exit(1)
"""


class NamespaceIsolationTest(unittest.TestCase):
    def run_test(self, mode="success", args=("--context", "fixture-context")):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, contents in (("kubectl", KUBECTL_STUB), ("helm", HELM_STUB)):
                path = root / name
                path.write_text(contents, encoding="utf-8")
                path.chmod(0o755)
            trace = root / "trace.jsonl"
            result = subprocess.run(
                ["bash", str(SCRIPT), *args],
                capture_output=True, text=True, timeout=20, check=False,
                env={**os.environ, "KUBECTL_BIN": str(root / "kubectl"),
                     "HELM_BIN": str(root / "helm"), "TRACE": str(trace),
                     "STATE": str(root / "state.json"), "MODE": mode},
            )
            commands = [json.loads(line) for line in trace.read_text().splitlines()] if trace.exists() else []
            return result, commands

    def test_requires_explicit_mode_or_context(self):
        for args in ((), ("--cleanup",), ("--context", "")):
            with self.subTest(args=args):
                result, commands = self.run_test(args=args)
                self.assertEqual(2, result.returncode, result.stdout + result.stderr)
                self.assertEqual([], commands)

    def test_render_failure_never_calls_kubernetes(self):
        result, commands = self.run_test(args=("--render-only",))
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(1, len(commands))
        self.assertEqual(["helm", "template"], commands[0][:2])

    def test_existing_namespace_aborts_before_creating_or_uninstalling(self):
        result, commands = self.run_test("collision")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("Refusing to reuse existing namespace", result.stderr)
        self.assertEqual(1, len(commands))
        self.assertEqual(["kubectl", "get", "namespace"], commands[0][:3])

    def test_failed_install_is_not_reported_as_pass_and_is_retained(self):
        result, commands = self.run_test("failed-install")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("Partial install may remain", result.stderr)
        self.assertNotIn("RESOURCE WIRING CHECKS PASSED", result.stdout)
        self.assertFalse(any("delete" in command or "uninstall" in command for command in commands))

    def test_success_uses_canonical_coordinator_url_and_owned_cleanup(self):
        result, commands = self.run_test()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("RESOURCE WIRING CHECKS PASSED", result.stdout)
        self.assertIn("Network policy enforcement, Pod readiness and authenticated SQL isolation: NOT TESTED",
                      result.stdout)
        self.assertTrue(any(any("PANGROVA_COORDINATOR_URL" in arg for arg in command)
                            for command in commands))
        self.assertTrue(any("uninstall" in command for command in commands))
        self.assertEqual(["kubectl", "delete", "namespace"], commands[-1][:3])

    def test_changed_namespace_owner_prevents_delete_and_fails_cleanup(self):
        result, commands = self.run_test("foreign")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("refusing to delete an unowned namespace", result.stderr)
        self.assertFalse(any("delete" in command or "uninstall" in command for command in commands))

    def test_changed_tenant_owner_prevents_uninstall_and_fails_cleanup(self):
        result, commands = self.run_test("foreign-tenant")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("refusing to uninstall an unowned tenant namespace", result.stderr)
        self.assertFalse(any("delete" in command or "uninstall" in command for command in commands))

    def test_unremoved_tenant_namespace_fails_cleanup_without_direct_deletion(self):
        result, commands = self.run_test("tenant-leftover")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("not proven removed", result.stderr)
        self.assertFalse(any("delete" in command for command in commands))


if __name__ == "__main__":
    unittest.main()
