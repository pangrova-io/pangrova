"""Actual parent + original Meta Helm chart render, never cluster installation."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import yaml

CHART = Path(__file__).resolve().parents[1]
HELM = os.environ.get("HELM_BINARY", "helm")
META_TEST = CHART.parent / "pangrova-meta/tests/test_render.py"
spec = importlib.util.spec_from_file_location("meta_render_fixture", META_TEST)
meta_fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(meta_fixture)


def values(voters=3, coordinators=2, workers=3):
    meta = meta_fixture.values(voters)
    meta["clients"] = [{"namespace": "candidate-system", "podLabels": {
        "app": "pangrova", "component": role, "app.kubernetes.io/instance": "pangrova-product-test"
    }} for role in ("coordinator", "worker")]
    result = {"image": {"repository": "registry.invalid/pangrova", "digest": "sha256:" + "c" * 64}, "meta": meta}
    for role, count in (("coordinator", coordinators), ("worker", workers)):
        result[role] = {"instances": [{"name": f"v{i}", "claimName": f"{role}-{i}-issued-state",
            "runtimeSecret": f"{role}-{i}-issued-runtime"} for i in range(count)]}
    return result


class ProductRender(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = tempfile.TemporaryDirectory(prefix="pangrova-helm-product-")
        cls.addClassCleanup(root.cleanup)
        directory = Path(root.name)
        cls.chart = directory / "pangrova"
        shutil.copytree(CHART, cls.chart, ignore=shutil.ignore_patterns("charts", "__pycache__"))
        shutil.copytree(CHART.parent / "pangrova-meta", directory / "pangrova-meta", ignore=shutil.ignore_patterns("__pycache__"))
        result = subprocess.run([HELM, "dependency", "build", str(cls.chart), "--skip-refresh"],
                                text=True, capture_output=True, timeout=60)
        if result.returncode:
            raise AssertionError(result.stdout + result.stderr)

    def render(self, config):
        return subprocess.run([HELM, "template", "pangrova-product-test", str(self.chart),
            "--namespace", "candidate-system", "--kube-version", "1.32.0", "--values", "-"],
            input=json.dumps(config), text=True, capture_output=True, timeout=45)

    def test_real_single_and_multi_voter_combined_chart(self):
        for counts in ((1, 1, 1), (3, 2, 3), (5, 2, 3)):
            with self.subTest(counts=counts):
                config = values(*counts)
                result = self.render(config)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn("postgres", result.stdout.lower())
                self.assertNotIn("noop", result.stdout.lower())
                objects = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
                statefulsets = [row for row in objects if row["kind"] == "StatefulSet"]
                meta = [row for row in statefulsets if row["metadata"]["labels"].get("app.kubernetes.io/name") == "pangrova-meta"]
                roles = [row for row in statefulsets if row not in meta]
                self.assertEqual(len(meta), counts[0]); self.assertEqual(len(roles), counts[1] + counts[2])
                for entry in meta:
                    container = entry["spec"]["template"]["spec"]["containers"][0]
                    self.assertIn("/usr/local/bin/meta-server", container["args"][0])
                    self.assertIn("probe-ready", container["readinessProbe"]["exec"]["command"][-1])
                claims, secrets = set(), set()
                for entry in roles:
                    self.assertEqual(entry["spec"]["replicas"], 1)
                    role = entry["metadata"]["labels"]["component"]
                    pod = entry["spec"]["template"]["spec"]
                    self.assertNotIn("fsGroup", pod["securityContext"])
                    container = pod["containers"][0]
                    claim = pod["volumes"][0]["persistentVolumeClaim"]["claimName"]
                    secret = container["envFrom"][0]["secretRef"]["name"]
                    self.assertNotIn(claim, claims); claims.add(claim)
                    self.assertNotIn(secret, secrets); secrets.add(secret)
                    self.assertEqual(container["args"], ["start", role])
                    self.assertTrue(container["image"].endswith("sha256:" + "c" * 64))
                    self.assertEqual(container["startupProbe"]["httpGet"]["path"], "/v1/health/live")
                    self.assertEqual(container["readinessProbe"]["httpGet"]["path"], "/v1/health")
                    mount = {m["mountPath"]: m for m in container["volumeMounts"]}
                    for path in (f"/opt/pangrova/config/{role}.yml", "/pangrova-role-input", "/pangrova-role-enrollment"):
                        self.assertTrue(mount[path]["readOnly"])
                    self.assertEqual(mount["/opt/pangrova/data"]["subPath"], "data")
                    self.assertFalse(mount["/opt/pangrova/data"].get("readOnly", False))
                    service = next(row for row in objects if row["kind"] == "Service" and row["metadata"]["name"] == entry["spec"]["serviceName"])
                    self.assertEqual(service["spec"]["selector"], entry["spec"]["selector"]["matchLabels"])
                self.assertEqual(len(claims),len(roles))

    def test_missing_or_shared_operator_inputs_and_legacy_options_fail_closed(self):
        negative = []
        negative.append(({}, None))
        config = values(); config["image"]["digest"] = "latest"; negative.append((config, "image digest"))
        config = values(); config["worker"]["instances"] = []; negative.append((config, "independently provisioned"))
        config = values(); config["worker"]["instances"][0]["claimName"] = config["coordinator"]["instances"][0]["claimName"]; negative.append((config, "must not share"))
        config = values(); config["worker"]["instances"][0]["runtimeSecret"] = ""; negative.append((config, "runtime Secret"))
        config = values(); config["meta"]["clients"] = []; negative.append((config, "client selectors"))
        config = values(); config["global"] = {"unsupportedOverride": True}; negative.append((config, "additional properties"))
        for key, value in (("metadata", {"host":"legacy.invalid"}), ("developmentMode",True), ("autoscaling",{"enabled":True}), ("shuffle",{"enabled":True}), ("multiTenancy",{"enabled":True})):
            config = values(); config[key]=value; negative.append((config, None))
        for configuration, expected in negative:
            result = self.render(configuration)
            self.assertNotEqual(result.returncode,0)
            if expected: self.assertIn(expected, result.stderr)


if __name__ == "__main__":
    unittest.main()
