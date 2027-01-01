"""The canonical Compose entry points are explicit MetaServer deployments.

These fixtures render the topology; they never issue a role or start a system.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy/docker"


def compose_command():
    configured = os.environ.get("PANGROVA_DOCKER_COMPOSE_BINARY")
    if configured:
        command = [configured]
    elif shutil.which("docker"):
        command = ["docker", "compose"]
    elif shutil.which("docker-compose"):
        command = ["docker-compose"]
    else:
        return None
    try:
        if subprocess.run([*command, "version"], capture_output=True, check=False, timeout=30).returncode:
            return None
    except OSError:
        return None
    return command


class MetaComposeTest(unittest.TestCase):
    def no_create_binding(self, command, env, directory, env_file):
        # Compose v2 omits false in JSON, while v5 can omit true. Require
        # distinct renderings and compare against the explicit false control.
        mounts = [{"type": "bind", "source": str(directory), "target": f"/probe-{i}",
                   "bind": {"create_host_path": enabled}}
                  for i, enabled in enumerate((False, True))]
        config = {"services": {"probe": {"image": "example.invalid/probe", "volumes": mounts}}}
        result = subprocess.run([*command, "--env-file", str(env_file), "-f", "-", "-p",
                                 "meta-bind-probe", "config", "--format", "json"],
                                input=json.dumps(config), cwd=directory, env=env,
                                text=True, capture_output=True, timeout=90)
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)["services"]["probe"]["volumes"]
        bindings = {row["target"]: row["bind"] for row in rendered}
        self.assertNotEqual(bindings["/probe-0"], bindings["/probe-1"])
        return bindings["/probe-0"]

    def test_no_postgresql_or_unconfigured_legacy_compose_path(self):
        for name in ("docker-compose.yml", "docker-compose-cluster.yml", "compose-services.yml", ".env.example"):
            text = (DEPLOY / name).read_text().lower()
            for legacy in ("postgres:", "postgresql", "pangrova_db_", "security.auth.type: noop", "pangrova_version:-latest"):
                self.assertNotIn(legacy, text, name)
        self.assertFalse((DEPLOY / "config/coordinator.yml").exists())
        self.assertFalse((DEPLOY / "config/worker.yml").exists())
        self.assertIn('/usr/local/bin/meta-server', (DEPLOY / 'compose-services.yml').read_text())
        self.assertIn('/usr/local/bin/pangrova-meta-probe-ready.sh', (DEPLOY / 'compose-services.yml').read_text())

    def rendered(self, cluster):
        command = compose_command()
        if not command:
            self.skipTest("Docker Compose CLI unavailable for actual offline template render")
        temporary = tempfile.TemporaryDirectory(prefix="pangrova-compose-render-")
        self.addCleanup(temporary.cleanup)
        directory = Path(temporary.name)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("PANGROVA_", "COMPOSE_"))}
        env.update(PANGROVA_META_IMAGE_REPOSITORY="registry.invalid/meta",
                   PANGROVA_META_IMAGE_SHA256="a" * 64,
                   PANGROVA_IMAGE_REPOSITORY="registry.invalid/pangrova",
                   PANGROVA_IMAGE_SHA256="b" * 64)
        counts = {"meta": 3 if cluster else 1, "coordinator": 2 if cluster else 1,
                  "worker": 3 if cluster else 1}
        for role, count in counts.items():
            for ordinal in range(1, count + 1):
                name = f"{role}-{ordinal}" if cluster else role
                variable = "PANGROVA_" + name.replace("-", "_").upper() + "_BUNDLE"
                bundle = directory / name
                if role == "meta":
                    for child in ("root", "state"):
                        (bundle / child).mkdir(parents=True)
                    (bundle / "root/meta-server.env").write_text("META_MODE=serve\nMETA_EXTRA_ARGS=\n")
                else:
                    for child in ("input", "enrollment", "data", "logs"):
                        (bundle / child).mkdir(parents=True)
                    (bundle / "runtime.env").write_text("FIXTURE=render-only\n")
                    (bundle / f"{role}.yml").write_text("{}\n")
                env[variable] = str(bundle)
        env_file = directory / "empty.env"
        env_file.touch()
        filename = "docker-compose-cluster.yml" if cluster else "docker-compose.yml"
        invocation = [*command, "--env-file", str(env_file), "-f", str(DEPLOY / filename),
                      "-p", "meta-fixture", "config", "--format", "json"]
        result = subprocess.run(invocation, cwd=DEPLOY, env=env, text=True, capture_output=True, timeout=90)
        self.assertEqual(result.returncode, 0, result.stderr)
        services = json.loads(result.stdout)["services"]
        no_create = self.no_create_binding(command, env, directory, env_file)
        self.assertNotIn("postgres", result.stdout.lower())
        self.assertEqual(len(services), sum(counts.values()))
        required_meta = {f"meta-{i}" if cluster else "meta" for i in range(1, counts["meta"] + 1)}
        self.assertEqual({name for name in services if name.startswith("meta")}, required_meta)
        data_sources = set()
        for name, service in services.items():
            role = name.split("-")[0]
            volumes = {row["target"]: row for row in service["volumes"]}
            for row in volumes.values():
                self.assertEqual(row["type"], "bind")
                self.assertEqual(row["bind"], no_create, (name, row["target"]))
            self.assertIn("@sha256:", service["image"])
            self.assertTrue(service["image"].endswith(("a" if role == "meta" else "b") * 64))
            if role == "meta":
                state = "/var/lib/pangrova-meta/root"
                self.assertEqual(set(volumes), {state, "/etc/pangrova-meta/root"})
                self.assertTrue(volumes["/etc/pangrova-meta/root"]["read_only"])
                self.assertEqual(service["healthcheck"]["test"], ["CMD", "/usr/local/bin/pangrova-meta-probe-ready.sh", "root"])
                self.assertIn("/usr/local/bin/meta-server", " ".join(service["command"]))
                self.assertFalse(service.get("depends_on"))
            else:
                state = "/opt/pangrova/data"
                for path in (f"/opt/pangrova/config/{role}.yml", "/pangrova-role-input", "/pangrova-role-enrollment"):
                    self.assertTrue(volumes[path]["read_only"], (name, path))
                self.assertEqual(set(service["depends_on"]), required_meta)
                self.assertTrue(all(dep["condition"] == "service_healthy" for dep in service["depends_on"].values()))
                self.assertEqual(service["command"], ["start", role])
                self.assertTrue(service["healthcheck"]["test"][-1].endswith("/v1/health"))
            self.assertFalse(volumes[state].get("read_only", False))
            self.assertNotIn(volumes[state]["source"], data_sources)
            data_sources.add(volumes[state]["source"])
        # An omitted required deployment input fails render, not a silently
        # invented role or tag. The fixture never invokes Docker Engine.
        env.pop("PANGROVA_META_IMAGE_SHA256")
        absent = subprocess.run(invocation, cwd=DEPLOY, env=env, text=True, capture_output=True, timeout=90)
        self.assertNotEqual(absent.returncode, 0)
        self.assertIn("PANGROVA_META_IMAGE_SHA256", absent.stderr)

    def test_actual_single_voter_render(self):
        self.rendered(cluster=False)

    def test_actual_three_voter_render(self):
        self.rendered(cluster=True)


if __name__ == "__main__":
    unittest.main()
