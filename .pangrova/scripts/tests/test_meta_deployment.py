"""MetaServer zero-PG bare-metal deployment validation and staging tests."""
import copy
import importlib.util
import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy/bare-metal/pangrova-meta"
SPEC = importlib.util.spec_from_file_location("meta_deployment", DEPLOY / "meta_deployment.py")
deployment = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(deployment)
PROVISION_SPEC = importlib.util.spec_from_file_location("meta_provision", DEPLOY / "provision.py")
provision = importlib.util.module_from_spec(PROVISION_SPEC)
PROVISION_SPEC.loader.exec_module(provision)
SCHEMA = ROOT / "pangrova-metastore/pangrova-metastore-server/config/operator-config.schema.json"
ROOT_EXAMPLE = SCHEMA.parent / "operator-config.example.json"
REMOTE_EXAMPLE = SCHEMA.parent / "operator-config.remote.example.json"


def write_pem(path: Path, private: bool, mode=None):
    if private:
        content = b"-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----END PRIVATE KEY-----\n"
    else:
        content = b"-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    os.chmod(path, mode if mode is not None else (0o600 if private else 0o644))


def build_bundle(directory: Path, config: dict, *, profile: str):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "config.json").write_text(json.dumps(config, indent=2))
    for path, private in deployment.config_paths(config):
        write_pem(directory / Path(path).name, private)
    if profile == "root":
        write_pem(directory / "probe-cert.pem", False)
        write_pem(directory / "probe-key.pem", True)
        (directory / "signed-manifest").write_bytes(b"signed-manifest-fixture")
        (directory / "canonical-genesis").write_bytes(b"canonical-genesis-fixture")
        (directory / "operator-public-key").write_bytes(b"\x11" * 32)
    else:
        (directory / "signed-target-bootstrap").write_bytes(b"signed-target-bootstrap-fixture")
    binary = directory / "release-meta-server"
    shutil.copyfile(shutil.which("true"), binary)
    os.chmod(binary, 0o755)
    return binary


class MetaDeploymentTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="pangrova-meta-deployment-test-")
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)

    def root_config(self):
        return json.loads(ROOT_EXAMPLE.read_text())

    def remote_config(self):
        return json.loads(REMOTE_EXAMPLE.read_text())

    def test_examples_and_schema_reject_legacy_and_missing_fields(self):
        root = self.root_config()
        remote = self.remote_config()
        self.assertEqual(deployment.validate_config(root, expect_authority="root")["authority"], "root")
        self.assertEqual(deployment.validate_config(remote, expect_authority="remote")["authority"], "remote")
        with self.assertRaises(ValueError):
            deployment.validate_config(root, expect_authority="remote")
        with self.assertRaises(ValueError):
            deployment.validate_config(remote, expect_authority="root")
        for name, config in (("root", root), ("remote", remote)):
            for legacy in ("postgres", "postgresql", "jdbc_url", "zookeeper", "zk", "etcd",
                           "recovery_daemon", "java_recovery_daemon", "legacy_pg", "fallback_backend"):
                mutated = copy.deepcopy(config)
                mutated[legacy] = {"enabled": True}
                with self.subTest(name=name, legacy=legacy), self.assertRaises(ValueError):
                    deployment.validate_config(mutated)
            mutated = copy.deepcopy(config)
            mutated["authority"]["postgres"] = {"url": "postgresql://legacy.invalid/meta"}
            with self.assertRaisesRegex(ValueError, "legacy"):
                deployment.validate_config(mutated)
            mutated = copy.deepcopy(config)
            mutated["authority"]["backup_provider" if name == "root" else "root_seeds"] = (
                {"https_uri": "jdbc:postgresql://legacy.invalid/meta"} if name == "root"
                else [{"group_id_hex": "726f6f74", "node_id": 0, "storage_generation": 1,
                       "process_incarnation_hex": "726f6f74", "certificate_sha256_hex": "11" * 32,
                       "https_uri": "zookeeper://legacy.invalid:2181", "dns_name": "legacy.invalid"}]
            )
            with self.assertRaises(ValueError):
                deployment.validate_config(mutated)
            mutated = copy.deepcopy(config)
            del mutated["host"]["shutdown_ms"]
            with self.assertRaises(ValueError):
                deployment.validate_config(mutated)
            mutated = copy.deepcopy(config)
            mutated["groups"][0]["storage"]["log_entries"] = 0
            with self.assertRaises(ValueError):
                deployment.validate_config(mutated)
            mutated = copy.deepcopy(config)
            mutated["storage_root"] = "/var/lib/../root"
            with self.assertRaises(ValueError):
                deployment.validate_config(mutated)
        # Real repository examples pass the CLI validator.
        for path, authority in ((ROOT_EXAMPLE, "root"), (REMOTE_EXAMPLE, "remote")):
            result = subprocess.run(
                [sys.executable, str(DEPLOY / "validate-deployment.py"), "config",
                 "--config", str(path), "--expect-authority", authority],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_env_examples_and_fail_closed_env_validation(self):
        for path, authority in (
            (DEPLOY / "meta-server.env.example", "root"),
            (DEPLOY / "probe-ready.env.example", "root"),
        ):
            probe_only = path.name.startswith("probe-ready")
            deployment.validate_env_file(path, expected_authority=authority, probe_only=probe_only)
        env = self.base / "meta-server.env"
        env.write_text(
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f742d70726f632d30\nMETA_EXTRA_ARGS=\n"
        )
        self.assertEqual(deployment.validate_env_file(env, expected_authority="root")["mode"], "serve")
        fresh = self.base / "fresh.env"
        fresh.write_text(
            "META_MODE=fresh-root\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f742d70726f632d30\n"
            'META_EXTRA_ARGS="/etc/pangrova-meta/root/signed-manifest /etc/pangrova-meta/root/canonical-genesis '
            '/etc/pangrova-meta/root/operator-public-key ' + "b" * 64 + '"\n'
        )
        parsed = deployment.validate_env_file(fresh, expected_authority="root")
        self.assertEqual(len(parsed["extra_args"]), 4)
        target = self.base / "target.env"
        target.write_text(
            "META_MODE=fresh-target\nMETA_CONFIG=/etc/pangrova-meta/target-0/config.json\n"
            "META_GROUP_HEX=64617461\nMETA_PROCESS_HEX=7461726765742d70726f632d30\n"
            'META_EXTRA_ARGS="/etc/pangrova-meta/target-0/signed-target-bootstrap 1 0 3"\n'
        )
        self.assertEqual(len(deployment.validate_env_file(target, expected_authority="remote")["extra_args"]), 4)
        bad_contents = [
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=\nPOSTGRES_URL=jdbc:postgresql://x\n",
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=/etc/x\n",
            "META_MODE=fresh-root\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=\n",
            "META_MODE=fresh-target\nMETA_CONFIG=/etc/pangrova-meta/target-0/config.json\n"
            "META_GROUP_HEX=64617461\nMETA_PROCESS_HEX=746172676574\n"
            "META_EXTRA_ARGS=\"/etc/x 1 0 0\"\n",
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=ABC\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=\n",
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=$(id)\n",
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=\n"
            "META_PROBE_KIND=root\n",
        ]
        for content in bad_contents:
            with self.subTest(content=content):
                path = self.base / "bad.env"
                path.write_text(content)
                with self.assertRaises(ValueError):
                    deployment.validate_env_file(path)
        bad_probe_contents = [
            # Server settings are not valid in the probe file.
            "META_PROBE_KIND=root\nMETA_PROBE_TIMEOUT_MS=2000\nMETA_MODE=serve\n",
            # Remote probes must not carry root-only readiness fields.
            "META_PROBE_KIND=remote\nMETA_PROBE_TIMEOUT_MS=2000\n"
            "META_PROBE_ENDPOINT=https://127.0.0.1:9403\n",
            # Missing kind and malformed endpoint authority/ports.
            "META_PROBE_TIMEOUT_MS=2000\n",
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_ENDPOINT=https://127.0.0.1:9403\n",
                "META_PROBE_ENDPOINT=https://user:pass@127.0.0.1:9403\n",
            ),
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_ENDPOINT=https://127.0.0.1:9403\n",
                "META_PROBE_ENDPOINT=https://127.0.0.1:9403/path\n",
            ),
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_ENDPOINT=https://127.0.0.1:9403\n",
                "META_PROBE_ENDPOINT=https://127.0.0.1\n",
            ),
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_TIMEOUT_MS=2000\n", "META_PROBE_TIMEOUT_MS=0\n"
            ),
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_TIMEOUT_MS=2000\n", "META_PROBE_TIMEOUT_MS=²\n"
            ),
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_OWNER_EPOCH=1\n", "META_PROBE_OWNER_EPOCH=18446744073709551616\n"
            ),
        ]
        for content in bad_probe_contents:
            with self.subTest(probe_content=content):
                path = self.base / "bad-probe.env"
                path.write_text(content)
                with self.assertRaises(ValueError):
                    deployment.validate_env_file(path, probe_only=True)

    def test_default_product_helm_owns_one_meta_dependency_and_explicit_roles(self):
        chart = ROOT / "deploy/helm/pangrova"
        manifest = (chart / "Chart.yaml").read_text()
        self.assertIn("name: pangrova-meta", manifest)
        self.assertIn("repository: file://../pangrova-meta", manifest)
        self.assertTrue((chart / "Chart.lock").is_file())
        values = (chart / "values.yaml").read_text().lower()
        self.assertNotIn("postgres", values)
        self.assertNotIn("noop", values)
        self.assertNotIn("tag: latest", values)
        role_template = (chart / "templates/role-statefulsets.yaml").read_text()
        self.assertIn("independently provisioned instance", role_template)
        self.assertIn("persistentVolumeClaim:", role_template)
        self.assertIn("/pangrova-role-enrollment", role_template)
        self.assertIn("path: /v1/health", role_template)
        self.assertNotIn("PANGROVA_DB_", role_template)
        schema = json.loads((chart.parent / "pangrova-meta/values.schema.json").read_text())
        self.assertFalse(schema["additionalProperties"])
        self.assertFalse(schema["properties"]["global"]["additionalProperties"])

    def test_systemd_unit_and_container_binary_path_contract(self):
        unit = (DEPLOY / "pangrova-meta@.service").read_text()
        deployment.validate_systemd_unit(unit)
        self.assertIn(
            "ExecStart=/usr/local/bin/meta-server $META_MODE $META_CONFIG $META_GROUP_HEX $META_PROCESS_HEX $META_EXTRA_ARGS",
            unit.splitlines())
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "validate-deployment.py"), "unit",
             "--unit", str(DEPLOY / "pangrova-meta@.service")],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        bad_units = [
            unit.replace("/usr/local/bin/meta-server", "/opt/other/meta-server"),
            unit.replace("KillSignal=SIGTERM", "KillSignal=SIGKILL"),
            unit + "\n# runs PostgreSQL\nAfter=postgresql.service\n",
            unit.replace("ExecStart=/usr/local/bin/meta-server", "ExecStart=/bin/sh -c /usr/local/bin/meta-server"),
            unit.replace("ExecStart=/usr/local/bin/meta-server", "ExecStartPre=/usr/bin/true\nExecStart=/usr/local/bin/meta-server"),
            unit + "\nExecStart=/usr/local/bin/meta-server serve /tmp/other.json\n",
            unit.replace("User=pangrova-meta\n", ""),
            unit.replace("Type=exec", "Type=simple"),
        ]
        for bad in bad_units:
            with self.assertRaises(ValueError):
                deployment.validate_systemd_unit(bad)
        dockerfile = ROOT / "deploy/docker/Dockerfile.meta"
        deployment.validate_dockerfile(dockerfile)
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "validate-deployment.py"), "dockerfile",
             "--dockerfile", str(dockerfile)],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        good_docker = dockerfile.read_text()
        for bad_docker in (
            good_docker.replace("/usr/local/bin/meta-server", "/opt/meta-server"),
            good_docker.replace("STOPSIGNAL SIGTERM", "STOPSIGNAL SIGKILL"),
            good_docker.replace("USER 10001:10001", "USER root"),
            good_docker.replace("FROM ubuntu:22.04@sha256:0a9887931b0e38af2e3487ed39e29436b0535c4f3f52e57745baaf79d1898956 AS release",
                                "FROM ubuntu:22.04 AS release"),
        ):
            with self.assertRaises(ValueError):
                deployment.validate_dockerfile(self._write("Dockerfile.bad", bad_docker))

    def _write(self, name: str, text: str) -> Path:
        path = self.base / name
        path.write_text(text)
        return path

    def test_live_host_stage_assigns_the_service_account_without_loosening_permissions(self):
        bundle = self.base / "ownership-bundle"
        binary = build_bundle(bundle, self.root_config(), profile="root")
        host = self.base.resolve() / "ownership-host"
        host.mkdir()
        # Inject the live-host identity selection for an isolated host root.
        # Call real chown with the executable's own IDs, requiring no privilege
        # and never modifying the cloud computer's actual system directories.
        uid, gid = os.geteuid(), os.getegid()
        with patch.object(provision, "host_service_owner", return_value=(uid, gid)) as owner, \
                patch.object(provision.os, "chown", wraps=os.chown) as chown, redirect_stdout(StringIO()):
            status = provision.main([
                "stage", "--source-dir", str(bundle), "--instance", "root", "--mode", "fresh-root",
                "--group-hex", "726f6f74", "--process-hex", "726f6f742d70726f632d30",
                "--host-root", str(host), "--release-binary", str(binary),
                "--operator-signer-sha256-hex", "c" * 64,
                "--probe-tls-server-name", "meta-0.example.invalid", "--probe-server-leaf-sha256-hex", "d" * 64,
                "--probe-owner-epoch", "1", "--probe-directory-revision", "1", "--probe-authority-epoch", "1",
            ])
        self.assertEqual(status, 0)
        owner.assert_called_once_with(host)
        inputs = host / "etc/pangrova-meta/root"
        state = host / "var/lib/pangrova-meta/root"
        self.assertEqual({invocation.args for invocation in chown.call_args_list},
                         {(path, uid, gid) for path in [inputs, state, *inputs.iterdir()]})
        for path in inputs.iterdir():
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600, path)
        for path in (state, inputs):
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o750, path)
        self.assertNotIn(host / "usr/local/bin/meta-server", {call.args[0] for call in chown.call_args_list})

    def test_root_voter_staging_layout_env_validation_and_missing_inputs(self):
        bundle = self.base / "root-bundle"
        binary = build_bundle(bundle, self.root_config(), profile="root")
        host = self.base / "root-host"
        host.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle), "--instance", "root", "--mode", "fresh-root",
             "--group-hex", "726f6f74", "--process-hex", "726f6f742d70726f632d30",
             "--host-root", str(host), "--release-binary", str(binary),
             "--operator-signer-sha256-hex", "c" * 64,
             "--probe-tls-server-name", "meta-0.example.invalid",
             "--probe-server-leaf-sha256-hex", "d" * 64,
             "--probe-directory-revision", "1",
             "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = json.loads(result.stdout)
        self.assertEqual(summary["mode"], "fresh-root")
        input_dir = host / "etc/pangrova-meta/root"
        self.assertTrue((input_dir / "config.json").is_file())
        self.assertEqual(stat.S_IMODE((input_dir / "config.json").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE((input_dir / "peer-key.pem").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE((input_dir / "probe-key.pem").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE((input_dir / "meta-server.env").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE((input_dir / "probe-ready.env").stat().st_mode), 0o600)
        binary_target = host / "usr/local/bin/meta-server"
        self.assertEqual(stat.S_IMODE(binary_target.stat().st_mode), 0o755)
        self.assertTrue((host / "var/lib/pangrova-meta/root").is_dir())
        self.assertEqual(stat.S_IMODE((host / "var/lib/pangrova-meta/root").stat().st_mode), 0o750)
        self.assertTrue((host / "etc/systemd/system/pangrova-meta@.service").is_file())
        self.assertTrue((host / "etc/sysusers.d/pangrova-meta.conf").is_file())
        self.assertTrue((host / "etc/tmpfiles.d/pangrova-meta.conf").is_file())
        env = deployment.validate_env_file(input_dir / "meta-server.env", expected_authority="root")
        self.assertEqual(env["extra_args"][3], "c" * 64)
        probe = deployment.validate_env_file(input_dir / "probe-ready.env", expected_authority="root", probe_only=True)
        self.assertEqual(probe["mode"], None)
        probe_env = (input_dir / "probe-ready.env").read_text()
        self.assertIn("META_PROBE_KIND=root", probe_env)
        self.assertIn("META_PROBE_ENDPOINT=https://127.0.0.1:9403", probe_env)
        self.assertIn("META_PROBE_SCOPE_ID_HEX=73797374656d2f726f6f742d6469726563746f72792f7631", probe_env)
        self.assertIn('META_PROBE_CLIENT_CERT=/etc/pangrova-meta/root/probe-cert.pem', probe_env)
        self.assertIn("META_PROBE_OWNER_EPOCH=1", probe_env)
        self.assertIn("META_PROBE_AUTHORITY_EPOCH=1", probe_env)
        # Validate the staged config with host-root mapping and the CLI.
        result = subprocess.run(
            [sys.executable, str(ROOT / "deploy/bare-metal/pangrova-meta/validate-deployment.py"),
             "config", "--config", str(input_dir / "config.json"), "--expect-authority", "root",
             "--check-files", "--host-root", str(host)],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        # Fail-closed input rejection: missing probe credential, wrong storage
        # root, private key permissions, legacy config and missing bootstrap.
        config = self.root_config()
        config["storage_root"] = "/var/lib/pangrova-meta/other"
        bad_bundle = self.base / "bad-bundle"
        build_bundle(bad_bundle, config, profile="root")
        bad_host = self.base / "bad-host"
        bad_host.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bad_bundle), "--instance", "root", "--mode", "serve",
             "--group-hex", "726f6f74", "--process-hex", "726f6f74",
             "--host-root", str(bad_host), "--release-binary", str(bad_bundle / "release-meta-server"),
             "--probe-tls-server-name", "meta-0.example.invalid",
             "--probe-server-leaf-sha256-hex", "d" * 64, "--probe-directory-revision", "1",
             "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("storage_root", result.stderr)
        # Private key source must be owner-only.
        bundle2 = self.base / "root-bundle-2"
        build_bundle(bundle2, self.root_config(), profile="root")
        os.chmod(bundle2 / "peer-key.pem", 0o644)
        host2 = self.base / "host2"
        host2.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle2), "--instance", "root", "--mode", "serve",
             "--group-hex", "726f6f74", "--process-hex", "726f6f74",
             "--host-root", str(host2), "--release-binary", str(bundle2 / "release-meta-server"),
             "--probe-tls-server-name", "meta-0.example.invalid",
             "--probe-server-leaf-sha256-hex", "d" * 64, "--probe-directory-revision", "1",
             "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("private key", result.stderr)
        # Missing bootstrap files and missing probe credentials fail closed.
        bundle3 = self.base / "root-bundle-3"
        build_bundle(bundle3, self.root_config(), profile="root")
        (bundle3 / "probe-cert.pem").unlink()
        host3 = self.base / "host3"
        host3.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle3), "--instance", "root", "--mode", "serve",
             "--group-hex", "726f6f74", "--process-hex", "726f6f74",
             "--host-root", str(host3), "--release-binary", str(bundle3 / "release-meta-server"),
             "--probe-tls-server-name", "meta-0.example.invalid",
             "--probe-server-leaf-sha256-hex", "d" * 64, "--probe-directory-revision", "1",
             "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("probe-cert.pem", result.stderr)
        # Legacy config keys are rejected before any host file is staged.
        legacy = self.root_config()
        legacy["postgres"] = {"jdbc_url": "jdbc:postgresql://localhost/meta"}
        bundle4 = self.base / "root-bundle-4"
        build_bundle(bundle4, legacy, profile="root")
        host4 = self.base / "host4"
        host4.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle4), "--instance", "root", "--mode", "serve",
             "--group-hex", "726f6f74", "--process-hex", "726f6f74",
             "--host-root", str(host4), "--release-binary", str(bundle4 / "release-meta-server"),
             "--probe-tls-server-name", "meta-0.example.invalid",
             "--probe-server-leaf-sha256-hex", "d" * 64, "--probe-directory-revision", "1",
             "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("legacy", result.stderr)
        self.assertFalse((host4 / "etc/pangrova-meta/root").exists())

    def test_remote_target_staging_layout_bootstrap_and_negative_paths(self):
        bundle = self.base / "target-bundle"
        binary = build_bundle(bundle, self.remote_config(), profile="remote")
        host = self.base / "target-host"
        host.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle), "--instance", "target-0", "--mode", "fresh-target",
             "--group-hex", "64617461", "--process-hex", "7461726765742d70726f632d30",
             "--host-root", str(host), "--release-binary", str(binary),
             "--root-created-term", "1", "--root-created-node", "0", "--root-created-index", "3"],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        input_dir = host / "etc/pangrova-meta/target-0"
        env = deployment.validate_env_file(input_dir / "meta-server.env", expected_authority="remote")
        self.assertEqual(env["mode"], "fresh-target")
        self.assertEqual(env["extra_args"], [
            "/etc/pangrova-meta/target-0/signed-target-bootstrap", "1", "0", "3"
        ])
        probe_env = (input_dir / "probe-ready.env").read_text()
        self.assertIn("META_PROBE_KIND=remote", probe_env)
        self.assertNotIn("META_PROBE_ENDPOINT", probe_env)
        result = subprocess.run(
            [sys.executable, str(ROOT / "deploy/bare-metal/pangrova-meta/validate-deployment.py"),
             "config", "--config", str(input_dir / "config.json"), "--expect-authority", "remote",
             "--check-files", "--host-root", str(host)],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        # Missing target bootstrap file fails closed.
        bundle2 = self.base / "target-bundle-2"
        build_bundle(bundle2, self.remote_config(), profile="remote")
        (bundle2 / "signed-target-bootstrap").unlink()
        host2 = self.base / "target-host-2"
        host2.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle2), "--instance", "target-0", "--mode", "fresh-target",
             "--group-hex", "64617461", "--process-hex", "7461726765742d70726f632d30",
             "--host-root", str(host2), "--release-binary", str(bundle2 / "release-meta-server"),
             "--root-created-term", "1", "--root-created-node", "0", "--root-created-index", "3"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("signed-target-bootstrap", result.stderr)
        # Ordinary serve rejects stray bootstrap coordinates.
        bundle3 = self.base / "target-bundle-3"
        build_bundle(bundle3, self.remote_config(), profile="remote")
        host3 = self.base / "target-host-3"
        host3.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle3), "--instance", "target-0", "--mode", "serve",
             "--group-hex", "64617461", "--process-hex", "7461726765742d70726f632d30",
             "--host-root", str(host3), "--release-binary", str(bundle3 / "release-meta-server"),
             "--root-created-term", "1", "--root-created-node", "0", "--root-created-index", "3"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must not supply target bootstrap", result.stderr)
        # Root authority cannot use remote target mode.
        bundle4 = self.base / "root-bundle-cross"
        build_bundle(bundle4, self.root_config(), profile="root")
        host4 = self.base / "host-cross"
        host4.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle4), "--instance", "root", "--mode", "fresh-target",
             "--group-hex", "726f6f74", "--process-hex", "726f6f74",
             "--host-root", str(host4), "--release-binary", str(bundle4 / "release-meta-server"),
             "--root-created-term", "1", "--root-created-node", "0", "--root-created-index", "3"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("cannot start in fresh-target", result.stderr)
        # Remote hosts reject root readiness probe arguments instead of ignoring them.
        bundle5 = self.base / "target-bundle-root-probe"
        build_bundle(bundle5, self.remote_config(), profile="remote")
        host5 = self.base / "target-host-root-probe"
        host5.mkdir()
        result = subprocess.run(
            [sys.executable, str(DEPLOY / "provision.py"), "stage",
             "--source-dir", str(bundle5), "--instance", "target-0", "--mode", "serve",
             "--group-hex", "64617461", "--process-hex", "7461726765742d70726f632d30",
             "--host-root", str(host5), "--release-binary", str(bundle5 / "release-meta-server"),
             "--probe-tls-server-name", "meta-0.example.invalid",
             "--probe-server-leaf-sha256-hex", "d" * 64,
             "--probe-directory-revision", "1",
             "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must not supply root readiness probe arguments", result.stderr)
        self.assertFalse((host5 / "etc/pangrova-meta/target-0").exists())

    def test_remote_readiness_exec_forwards_only_the_local_voter_and_rejects_malformed_inputs(self):
        # Trace only these credential-free fixtures. The actual wrapper must
        # exec the production binary, even when the local config is missing.
        instance = self.base / "target-0"
        instance.mkdir()
        config = str(instance / "missing.json")
        group, process = "00746172676574", "7001"
        server = instance / "meta-server.env"
        probe = instance / "probe-ready.env"
        settings = (f"META_MODE=serve\nMETA_CONFIG={config}\nMETA_GROUP_HEX={group}\n"
                    f"META_PROCESS_HEX={process}\nMETA_EXTRA_ARGS=\n")
        remote = "META_PROBE_KIND=remote\nMETA_PROBE_TIMEOUT_MS=2000\n"

        def invoke(*extra):
            result = subprocess.run(
                ["sh", "-x", str(DEPLOY / "probe-ready.sh"), instance.name, str(self.base), *extra],
                env={**os.environ, "PS4": "+ "}, text=True, capture_output=True, timeout=30,
            )
            commands = [shlex.split(line[2:]) for line in result.stderr.splitlines() if line.startswith("+ exec ")]
            return result.returncode, commands

        probe.write_text(remote)
        deployment.validate_env_file(probe, expected_authority="remote", probe_only=True)
        for mode in ("serve", "fresh-target", "resume-target"):
            with self.subTest(mode=mode):
                extra = "" if mode == "serve" else '"/inputs/signed-target-bootstrap 1 2 3"'
                server.write_text(settings.replace("=serve", "=" + mode).replace("ARGS=", "ARGS=" + extra))
                deployment.validate_env_file(server, expected_authority="remote")
                code, commands = invoke()
                self.assertEqual(commands, [["exec", deployment.CANONICAL_BINARY, "probe-remote-ready",
                                             config, group, process, "2000"]])
                # A missing binary is reported as 1 or 127 depending on /bin/sh.
                # An installed server rejects the missing configuration with 1.
                self.assertIn(code, (1, 127))
        server.write_text(settings)
        with self.subTest(extra_argument=True):
            self.assertEqual(invoke("unexpected"), (2, []))
        for bad_server, bad_probe in [
            (settings, remote + 'META_PROBE_ENDPOINT=""\n'),
            (settings, remote + "META_PROBE_GROUP_HEX=\n"),
            (settings, remote.replace("2000", "02000")),
            (settings.replace(config, '"/inputs/$variable.json"'), remote),
            (settings.replace(config, "/inputs/`name`.json"), remote),
            (settings.replace(group, "ABC0"), remote),
            (settings.replace(process, "123"), remote),
        ]:
            with self.subTest(server=bad_server, probe=bad_probe):
                server.write_text(bad_server)
                probe.write_text(bad_probe)
                with self.assertRaises(ValueError):
                    deployment.validate_env_file(server, expected_authority="remote")
                    deployment.validate_env_file(probe, expected_authority="remote", probe_only=True)
                self.assertEqual(invoke(), (2, []))

    def test_probe_ready_shell_rejects_invalid_env_before_exec(self):
        script = DEPLOY / "probe-ready.sh"
        result = subprocess.run(["sh", "-n", str(script)], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        etc = self.base / "etc"
        instance = etc / "root"
        instance.mkdir(parents=True)
        shutil.copyfile(DEPLOY / "meta-server.env.example", instance / "meta-server.env")
        shutil.copyfile(DEPLOY / "probe-ready.env.example", instance / "probe-ready.env")
        # Positive validation reaches the canonical binary path; if this host
        # has no installed binary the shell reports that exact path (127), never
        # a legacy or alternate authority.
        positive = subprocess.run(["sh", str(script), "root", str(etc)], capture_output=True, text=True, timeout=30)
        if not Path("/usr/local/bin/meta-server").exists():
            self.assertNotEqual(positive.returncode, 2, positive.stderr)
            self.assertIn("/usr/local/bin/meta-server", positive.stderr)
        else:
            self.assertIn(positive.returncode, (0, 1), positive.stderr)
        remote_root_key_root = self.base / "remote-root-key"
        remote_root_key_instance = remote_root_key_root / "root"
        remote_root_key_instance.mkdir(parents=True)
        (remote_root_key_instance / "meta-server.env").write_text(
            "META_MODE=serve\nMETA_CONFIG=/etc/pangrova-meta/root/config.json\n"
            "META_GROUP_HEX=726f6f74\nMETA_PROCESS_HEX=726f6f74\nMETA_EXTRA_ARGS=\n"
        )
        (remote_root_key_instance / "probe-ready.env").write_text(
            (DEPLOY / "probe-ready.env.example").read_text().replace(
                "META_PROBE_KIND=root", "META_PROBE_KIND=remote"
            )
        )
        bad_remote = subprocess.run(["sh", str(script), "root", str(remote_root_key_root)],
                                    capture_output=True, text=True, timeout=30)
        self.assertEqual(bad_remote.returncode, 2, bad_remote.stderr)
        bad_variants = {
            "bad leaf": ("META_PROBE_SERVER_LEAF_SHA256_HEX=" + "0" * 64,
                         "META_PROBE_SERVER_LEAF_SHA256_HEX=" + "A" * 64),
            "bad endpoint": ("META_PROBE_ENDPOINT=https://127.0.0.1:9403",
                             "META_PROBE_ENDPOINT=http://127.0.0.1:9403"),
            "bad timeout": ("META_PROBE_TIMEOUT_MS=2000", "META_PROBE_TIMEOUT_MS=0"),
            "legacy key": ("META_PROBE_KIND=root", "POSTGRES_URL=jdbc:postgresql://x\nMETA_PROBE_KIND=root"),
            "duplicate key": ("META_PROBE_KIND=root", "META_PROBE_KIND=root\nMETA_PROBE_KIND=root"),
        }
        for label, (old, new) in bad_variants.items():
            with self.subTest(label=label):
                root = self.base / f"bad-{label.replace(' ', '-')}"
                target = root / "root"
                target.mkdir(parents=True)
                meta_env = (instance / "meta-server.env").read_text()
                probe_env = (instance / "probe-ready.env").read_text()
                if label == "legacy key":
                    probe_env = probe_env.replace(old, new)
                else:
                    probe_env = probe_env.replace(old, new)
                (target / "meta-server.env").write_text(meta_env)
                (target / "probe-ready.env").write_text(probe_env)
                bad = subprocess.run(["sh", str(script), "root", str(root)],
                                     capture_output=True, text=True, timeout=30)
                self.assertEqual(bad.returncode, 2, bad.stderr)


if __name__ == "__main__":
    unittest.main()
