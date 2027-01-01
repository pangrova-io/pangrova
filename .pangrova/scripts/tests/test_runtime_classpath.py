"""Launcher tests: select the actual role closure without scanning unrelated target JARs."""
import hashlib
import json
import os
import sys
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import call, patch
import importlib.util
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[3]
HELPER = ROOT / 'bin' / 'pangrova-classpath.sh'


class RuntimeClasspathTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='pangrova role classpath ')
        self.addCleanup(self.directory.cleanup)
        # The stager canonicalizes role directories before emitting -cp entries, and macOS
        # exposes TMPDIR through a /var -> /private/var symlink. Compare one path form.
        self.home = Path(self.directory.name).resolve()

    def resolve(self, role, home=None):
        return subprocess.run(
            ['bash', '-c', 'source "$1"; pangrova_runtime_classpath "$2"',
             'classpath-test', str(HELPER), role],
            env={**os.environ, 'PANGROVA_HOME': str(home or self.home)},
            text=True, capture_output=True)

    def package(self, module, artifact, dependencies):
        target = self.home / module / 'target'
        (target / 'maven-archiver').mkdir(parents=True)
        (target / 'maven-archiver/pom.properties').write_text(
            f'artifactId={artifact}\nversion=1-test\n')
        jar = target / f'{artifact}-1-test.jar'
        jar.touch()
        (target / 'runtime-classpath.txt').write_text(':'.join(map(str, dependencies)))
        return jar

    def test_nested_coordinator_uses_only_resolved_runtime_dependencies(self):
        dependency = self.home / 'shared dependency.jar'
        dependency.touch()
        jar = self.package('pangrova-server/pangrova-server-coordinator',
                           'pangrova-server-coordinator', [dependency])
        unrelated = self.home / 'pangrova-worker/target/worker.jar'
        unrelated.parent.mkdir(parents=True)
        unrelated.touch()
        result = self.resolve('coordinator')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip().split(':'), [str(jar), str(dependency)])

    def test_missing_dependency_is_rejected_without_scanning_other_artifacts(self):
        self.package('pangrova-server/pangrova-server-worker', 'pangrova-server-worker',
                     [self.home / 'absent.jar'])
        result = self.resolve('worker')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('dependency is missing', result.stderr)
        self.assertEqual(result.stdout, '')

    def test_empty_entry_is_rejected_instead_of_adding_current_directory(self):
        self.package('pangrova-standalone', 'pangrova-standalone', ['', ''])
        self.assertNotEqual(self.resolve('standalone').returncode, 0)

    def test_incomplete_role_distribution_cannot_load_unlisted_jars(self):
        role_lib = self.home / 'lib/coordinator'
        role_lib.mkdir(parents=True)
        role_jar = role_lib / 'server.jar'
        role_jar.touch()
        (self.home / 'lib/worker.jar').touch()
        result = self.resolve('coordinator')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('classpath.list', result.stderr)
        self.assertEqual(result.stdout, '')

    def test_role_manifest_preserves_maven_order_and_rejects_a_missing_member(self):
        lib = self.home / 'lib/coordinator'
        lib.mkdir(parents=True)
        jars = [lib / name for name in ('z.jar', 'a.jar')]
        for jar in jars:
            jar.touch()
        (lib / 'classpath.list').write_text('z.jar\na.jar\n')
        (lib / 'unlisted.jar').touch()
        self.assertEqual(self.resolve('coordinator').stdout.strip().split(':'), list(map(str, jars)))
        jars[0].unlink()
        result = self.resolve('coordinator')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, '')

    def test_role_scripts_pass_each_config_path_as_one_argument(self):
        java = self.home / 'jdk/bin/java'
        java.parent.mkdir(parents=True)
        java.write_text(f'#!{sys.executable}\nimport json, sys\n'
                        """if "-version" in sys.argv: print('java version "17"')\n"""
                        'else: print(json.dumps(sys.argv[1:]))\n')
        java.chmod(0o755)
        config = str(self.home / 'explicit [x] role.yml')
        for role in ('coordinator', 'worker', 'standalone'):
            with self.subTest(role=role):
                lib = self.home / 'lib' / role
                lib.mkdir(parents=True)
                (lib / 'entry.jar').touch()
                (lib / 'classpath.list').write_text('entry.jar\n')
                result = subprocess.run(
                    ['bash', str(ROOT / 'bin' / f'pangrova-{role}.sh'), '--config', config],
                    env={**os.environ, 'JAVA_HOME': str(java.parents[1]), 'PANGROVA_HOME': str(self.home)},
                    text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                argv = json.loads(result.stdout.splitlines()[-1])
                self.assertEqual(argv[argv.index('--config') + 1:], [config])

    def test_role_launchers_export_the_relocated_home_to_the_yaml_resolver(self):
        import shutil
        scripts = self.home / "bin"
        scripts.mkdir()
        for name in ("pangrova-classpath.sh", "pangrova-java-options.sh",
                     "pangrova-coordinator.sh", "pangrova-worker.sh", "pangrova-standalone.sh"):
            shutil.copyfile(ROOT / "bin" / name, scripts / name)
        (self.home / "etc").mkdir()
        java = self.home / "jdk/bin/java"
        java.parent.mkdir(parents=True)
        java.write_text(f"#!{sys.executable}\nimport json, os, sys\n"
                        "if '-version' in sys.argv: print('java version \"17\"')\n"
                        "else: print(json.dumps([os.environ['PANGROVA_HOME'], sys.argv[1:]]))\n")
        java.chmod(0o755)
        env = {**os.environ, "JAVA_HOME": str(java.parents[1])}
        for name in ("PANGROVA_HOME", "PANGROVA_CONF_DIR", "PANGROVA_LOG_DIR"):
            env.pop(name, None)

        for role in ("coordinator", "worker", "standalone"):
            with self.subTest(role=role):
                config = self.home / "etc" / f"{role}.yml"
                config.write_text("connector:\n  plugin-directory: "
                                  f'"${{PANGROVA_HOME}}/lib/{role}/plugins"\n')
                lib = self.home / "lib" / role
                lib.mkdir(parents=True)
                (lib / "entry.jar").touch()
                (lib / "classpath.list").write_text("entry.jar\n")
                result = subprocess.run(["bash", str(scripts / f"pangrova-{role}.sh")],
                                        cwd=self.home.parent, env=env, text=True, capture_output=True)
                self.assertEqual(0, result.returncode, result.stderr)
                home, args = json.loads(result.stdout.splitlines()[-1])
                self.assertEqual(str(self.home), home)
                self.assertEqual([str(config)], args[args.index("--config") + 1:])

    def test_stager_probes_only_staged_roles_without_inherited_classpath(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        role_dir = self.home / "lib/standalone"
        role_dir.mkdir(parents=True)
        names = ["second.jar", "first.jar"]
        for name in names:
            (role_dir / name).touch()
        java = self.home / "jdk/bin/java"
        java.parent.mkdir(parents=True)
        evidence = self.home / "probe.json"
        java.write_text(f"#!{sys.executable}\nimport json, os, pathlib, sys\n"
                        "pathlib.Path(os.environ['PROBE_EVIDENCE']).write_text(json.dumps({"
                        "'args': sys.argv[1:], 'source': pathlib.Path(sys.argv[3]).read_text(), "
                        "'classpath': os.environ.get('CLASSPATH'), "
                        "'options': os.environ.get('JAVA_TOOL_OPTIONS')}))\n")
        java.chmod(0o755)
        with patch.dict(os.environ, {"JAVA_HOME": str(java.parents[1]), "CLASSPATH": "unexpected",
                                     "JAVA_TOOL_OPTIONS": "unexpected", "PROBE_EVIDENCE": str(evidence)}):
            for role, expected in (("coordinator", ["COORDINATOR"]), ("worker", ["WORKER"]),
                                   ("standalone", ["COORDINATOR", "WORKER"])):
                with self.subTest(role=role):
                    stage.verify_connector_roles(role, role_dir, names)
                    record = json.loads(evidence.read_text())
                    self.assertEqual(record["args"][:2], ["-cp", os.pathsep.join(
                        str(role_dir / name) for name in names)])
                    self.assertEqual(record["args"][3:], [str(role_dir), *expected])
                    self.assertIn("ConnectorPluginInventory.open", record["source"])
                    self.assertIsNone(record["classpath"])
                    self.assertIsNone(record["options"])
            for role, expected in (("coordinator", ["s3", "oss"]), ("worker", ["local", "s3", "oss"]),
                                   ("standalone", ["local", "s3", "oss"])):
                with self.subTest(filesystem_role=role):
                    stage.verify_filesystem_roles(role, role_dir, names)
                    record = json.loads(evidence.read_text())
                    self.assertEqual(record["args"][:2], ["-cp", os.pathsep.join(
                        str(role_dir / name) for name in names)])
                    self.assertEqual(record["args"][3:], [str(role_dir), *expected])
                    self.assertIn("ObjectStoreProviders.open", record["source"])
                    self.assertIsNone(record["classpath"])
                    self.assertIsNone(record["options"])
            java.write_text("#!/bin/sh\nexit 1\n")
            with self.assertRaises(subprocess.CalledProcessError):
                stage.verify_connector_roles("coordinator", role_dir, names)
            with self.assertRaises(subprocess.CalledProcessError):
                stage.verify_filesystem_roles("coordinator", role_dir, names)

    def test_isolated_lance_probe_uses_exact_plugin_manifest_not_host_mediation(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        private = self.home / "lance-private.jar"
        private.write_bytes(b"independently resolved dependency")
        application = self.package(stage.LANCE_MODULE, "pangrova-connector-lance", [private])
        application.write_bytes(b"actual staged provider bytes")
        role = self.home / "lib/standalone"
        role.mkdir(parents=True)
        (role / application.name).write_bytes(application.read_bytes())
        (role / "server.jar").write_bytes(b"serving host")
        manifest = f"server.jar\n{application.name}\n"
        (role / "classpath.list").write_text(manifest)
        java = self.home / "jdk/bin/java"
        java.parent.mkdir(parents=True)
        evidence = self.home / "isolated-probe.json"
        java.write_text(f"#!{sys.executable}\nimport json, os, pathlib, sys\n"
                        "root = pathlib.Path(sys.argv[4]) / 'lance'\n"
                        "pathlib.Path(os.environ['PROBE_EVIDENCE']).write_text(json.dumps({"
                        "'args': sys.argv[1:], 'source': pathlib.Path(sys.argv[3]).read_text(), "
                        "'files': {p.name:p.read_text() for p in root.iterdir()}, "
                        "'classpath': os.environ.get('CLASSPATH')}))\n")
        java.chmod(0o755)
        with patch.dict(os.environ, {"JAVA_HOME": str(java.parents[1]), "CLASSPATH": "unrelated",
                                     "PROBE_EVIDENCE": str(evidence)}):
            stage.verify_isolated_lance(self.home, role)
            record = json.loads(evidence.read_text())
            self.assertEqual(record["args"][:2], ["-cp", str(role / "server.jar")])
            self.assertEqual(record["args"][5:], ["COORDINATOR", "WORKER"])
            self.assertEqual(record["files"], {
                application.name: "actual staged provider bytes",
                private.name: "independently resolved dependency"})
            self.assertIn("getMetadata(session).listSchemaNames(session)", record["source"])
            for warehouse in ("file:///release-probe/warehouse", "s3://release-probe/warehouse",
                              "oss://release-probe/warehouse"):
                self.assertIn(warehouse, record["source"])
            self.assertIn("RoutePolicy.REQUIRE_STANDARD_BINDING", record["source"])
            self.assertIsNone(record["classpath"])
            self.assertEqual((role / "classpath.list").read_text(), manifest)
            self.assertFalse(Path(record["args"][3]).exists())
            (role / application.name).write_bytes(b"unrelated role artifact")
            with self.assertRaisesRegex(ValueError, "differs from the staged standalone"):
                stage.verify_isolated_lance(self.home, role)

    def test_isolated_catalog_qualification_reopens_one_warehouse_across_actual_role_inventories(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        (self.home / "pom.xml").write_text(
            "<project><properties><paimon.version>2.1.1</paimon.version>"
            "<iceberg.version>1.12.0</iceberg.version><iceberg-oss-sdk.version>3.18.5</iceberg-oss-sdk.version>"
            "</properties></project>")
        paimon_sdks = []
        for module in stage.PAIMON_RUNTIME_MODULES:
            sdk = self.home / f"paimon-{module}-2.1.1.jar"
            if module == "codegen-loader":
                # Packaging fixture mirrors the official SDK's embedded layout;
                # the real release probe separately executes the actual generated projection.
                with ZipFile(sdk, "w") as jar:
                    for prefix, component in (("", "paimon-codegen-loader"),
                                              ("paimon-codegen/", "paimon-codegen")):
                        jar.writestr(f"{prefix}META-INF/maven/org.apache.paimon/{component}/pom.properties",
                                     f"groupId=org.apache.paimon\nartifactId={component}\nversion=2.1.1\n")
                    for name in stage.PAIMON_CODEGEN_CLASSES:
                        jar.writestr(name, b"fixture class entry")
            else:
                sdk.write_bytes(f"resolved Paimon {module} dependency".encode())
            paimon_sdks.append(sdk)
        paimon_shade = self.home / "paimon-shade-guava-0.8.0.jar"
        paimon_shade.write_bytes(b"resolved Paimon private shaded dependency")
        paimon_sdks.append(paimon_shade)
        iceberg_sdks = []
        lock_entries = []
        for module in stage.ICEBERG_RUNTIME_MODULES:
            sdk = self.home / f"iceberg-{module}-1.12.0.jar"
            sdk.write_bytes(module.encode())
            iceberg_sdks.append(sdk)
            lock_entries.append(f"{hashlib.sha512(sdk.read_bytes()).hexdigest()}  "
                                f"org/apache/iceberg/iceberg-{module}/1.12.0/{sdk.name}")
        lock = self.home / ".pangrova/scripts/iceberg-release.sha512"
        lock.parent.mkdir(parents=True)
        lock.write_text("\n".join(lock_entries) + "\n")
        oss = self.home / "aliyun-sdk-oss-3.18.5.jar"
        oss.write_bytes(b"resolved OSS SDK dependency")
        iceberg_sdks.append(oss)
        candidates = {}
        for provider, module, version, dependencies in (
                ("paimon", stage.PAIMON_MODULE, "2.1.1", paimon_sdks),
                ("iceberg", stage.ICEBERG_MODULE, "1.12.0", iceberg_sdks)):
            application = self.package(module, f"pangrova-connector-{provider}", dependencies)
            application.write_bytes(f"actual staged {provider} bytes".encode())
            candidates[provider] = (application, version, dependencies)
        for selected, verify, installed in (
                (("paimon",), stage.verify_isolated_paimon, False),
                (("iceberg",), stage.verify_isolated_iceberg, False),
                (("paimon", "iceberg"), stage.verify_co_resident_catalogs, False),
                (("iceberg",), stage.install_isolated_iceberg, True),
                (("paimon",), stage.install_isolated_paimon, True),
                (("paimon", "iceberg"), stage.install_co_resident_catalogs, True)):
            with self.subTest(selected=selected, installed=installed):
                if installed:
                    library = self.home / ("installed-" + "-".join(selected)) / "lib"
                else:
                    library = self.home / "lib" / "-".join(selected)
                manifests = {}
                expected_hosts = {}
                shared = self.home / "shared-filesystem.jar"
                shared.write_bytes(b"actual role shared dependency")
                for role in stage.CONNECTOR_ROLES:
                    directory = library / role
                    directory.mkdir(parents=True)
                    (directory / f"{role}.jar").write_bytes(role.encode())
                    names = [f"{role}.jar"]
                    retained = list(names)
                    for dependency in (shared, oss):
                        (directory / dependency.name).write_bytes(dependency.read_bytes())
                        names.append(dependency.name)
                        retained.append(dependency.name)
                    for provider, (application, _, dependencies) in candidates.items():
                        private = [application, *[dependency for dependency in dependencies
                                                if dependency.name.startswith(f"{provider}-")]]
                        for dependency in private:
                            (directory / dependency.name).write_bytes(dependency.read_bytes())
                            if installed:
                                (library / dependency.name).write_bytes(dependency.read_bytes())
                            names.append(dependency.name)
                            if provider not in selected:
                                retained.append(dependency.name)
                    expected_hosts[role] = retained
                    manifests[role] = "\n".join(names) + "\n"
                    (directory / "classpath.list").write_text(manifests[role])

                evidence = []

                def probe(role_dir, names, root, class_name, source, arguments):
                    self.assertEqual(names, expected_hosts[role_dir.name])
                    if installed:
                        self.assertEqual(root, role_dir / "plugins")
                        self.assertEqual((role_dir / "classpath.list").read_text().splitlines(),
                                         expected_hosts[role_dir.name])
                    self.assertEqual(class_name, "ReleaseIsolatedCatalogProbe")
                    self.assertIn("metadata.createTable(session, DEFINITION)", source)
                    self.assertIn("metadata.getTableMetadata(session, handle)", source)
                    self.assertIn("inventory.acquireService", source)
                    self.assertIn("requireIndependentDependencies", source)
                    self.assertIn("host.loadClass(format.sdk)", source)
                    self.assertIn("generateProjection", source)
                    self.assertIn("active.get(remaining).reopen()", source)
                    self.assertTrue(Path(arguments[0]).is_dir())
                    self.assertEqual(int(arguments[2]), len(selected))
                    for index, provider in enumerate(selected):
                        application, version, dependencies = candidates[provider]
                        actual_provider, artifact, actual_version = arguments[3 + 3 * index:6 + 3 * index]
                        self.assertEqual((actual_provider, actual_version), (provider, version))
                        self.assertEqual(Path(artifact).read_bytes(), application.read_bytes())
                        for dependency in dependencies:
                            self.assertEqual((root / provider / dependency.name).read_bytes(),
                                             dependency.read_bytes())
                        self.assertTrue((Path(arguments[0]) / provider).is_dir())
                    evidence.append((role_dir.name, arguments))

                with patch.object(stage, "probe_isolated_connector", side_effect=probe):
                    verify(self.home, library)
                self.assertEqual([role for role, _ in evidence], ["coordinator", "worker", "standalone"])
                self.assertEqual([args[1] for _, args in evidence], ["true", "false", "false"])
                self.assertEqual([args[3 + 3 * len(selected):] for _, args in evidence],
                                 [("COORDINATOR",), ("WORKER",), ("COORDINATOR", "WORKER")])
                self.assertEqual(len({args[0] for _, args in evidence}), 1)
                self.assertFalse(Path(evidence[0][1][0]).exists())
                if installed:
                    evidence.clear()
                    with patch.object(stage, "probe_isolated_connector", side_effect=probe), \
                            patch.object(stage, "verify_filesystem_roles") as filesystems:
                        stage.verify_installed_isolated_roles(self.home, library, selected)
                    self.assertEqual(filesystems.call_args_list, [
                        call(role, library / role, expected_hosts[role]) for role in stage.CONNECTOR_ROLES])
                    self.assertEqual([role for role, _ in evidence], ["coordinator", "worker", "standalone"])
                    self.assertFalse(Path(evidence[0][1][0]).exists())
                for role, manifest in manifests.items():
                    role_dir = library / role
                    self.assertEqual((role_dir / "classpath.list").read_text().splitlines(),
                                     expected_hosts[role] if installed else manifest.splitlines())
                    for provider, (application, _, dependencies) in candidates.items():
                        for dependency in [application, *[item for item in dependencies
                                                          if item.name.startswith(f"{provider}-")]]:
                            if installed and provider in selected:
                                self.assertFalse((role_dir / dependency.name).exists())
                                self.assertEqual((role_dir / "plugins" / provider / dependency.name).read_bytes(),
                                                 dependency.read_bytes())
                                self.assertEqual((library / dependency.name).read_bytes(), dependency.read_bytes())
                            else:
                                self.assertEqual((role_dir / dependency.name).read_bytes(), dependency.read_bytes())
                    for dependency in (shared, oss):
                        self.assertEqual((role_dir / dependency.name).read_bytes(), dependency.read_bytes())
                    if installed:
                        result = self.resolve(role, library.parent)
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout.strip().split(":"), [
                            str(role_dir / name) for name in expected_hosts[role]])

    def test_staged_plugin_survives_in_place_rebuild_of_module_and_dependencies(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        artifacts = [self.home / "connector.jar", self.home / "sdk.jar"]
        for artifact in artifacts:
            artifact.write_bytes(artifact.name.encode())
        plugin = stage.stage_connector_plugin(self.home / "plugins", artifacts, "lance")
        for artifact in artifacts:
            artifact.write_bytes(b"parallel build")
            staged = plugin.parent / artifact.name
            self.assertEqual(staged.read_bytes(), artifact.name.encode())
            self.assertFalse(staged.samefile(artifact))

    def test_extracted_role_replay_checks_complete_private_runtime(self):
        import shutil
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        private = self.home / "arrow-private.jar"
        private.write_bytes(b"independently resolved Arrow dependency")
        shared = self.home / "protobuf-private.jar"
        shared.write_bytes(b"independently resolved protobuf dependency")
        application = self.package(stage.LANCE_MODULE, "pangrova-connector-lance", [private, shared])
        application.write_bytes(b"actual staged provider bytes")
        library = self.home / "lib"
        for role in stage.CONNECTOR_ROLES:
            role_dir = library / role
            role_dir.mkdir(parents=True)
            (role_dir / "classpath.list").write_text("host.jar\n")
            (role_dir / "host.jar").write_bytes(b"host")
            stage.stage_connector_plugin(role_dir / "plugins", [application, private, shared], "lance")
        relocated = self.home / "extracted role" / "lib"
        shutil.copytree(library, relocated)
        extracted = relocated / "coordinator" / "plugins" / "lance"
        with patch.object(stage, "probe_isolated_lance") as probe, \
                patch.object(stage, "verify_filesystem_roles") as filesystems:
            stage.verify_installed_isolated_roles(self.home, relocated, ("lance",))
            self.assertEqual(filesystems.call_args_list, [
                call(role, relocated / role, ["host.jar"]) for role in stage.CONNECTOR_ROLES])
            self.assertEqual(probe.call_count, len(stage.CONNECTOR_ROLES))
            probe.reset_mock()

            # Ordinary incomplete, stale or extra distribution members must not qualify.
            (extracted / private.name).unlink()
            with self.assertRaisesRegex(ValueError, "runtime inventory differs in coordinator"):
                stage.verify_installed_isolated_roles(self.home, relocated, ("lance",))
            probe.assert_not_called()
            shutil.copyfile(private, extracted / private.name)
            (extracted / shared.name).write_bytes(b"another ordinary dependency revision")
            with self.assertRaisesRegex(ValueError, "runtime artifact differs in coordinator"):
                stage.verify_installed_isolated_roles(self.home, relocated, ("lance",))
            probe.assert_not_called()
            shutil.copyfile(shared, extracted / shared.name)
            extra = extracted / "unselected.jar"
            extra.write_bytes(b"unrelated packaged dependency")
            with self.assertRaisesRegex(ValueError, "runtime inventory differs in coordinator"):
                stage.verify_installed_isolated_roles(self.home, relocated, ("lance",))
            probe.assert_not_called()
            extra.unlink()
            stage.verify_installed_isolated_roles(self.home, relocated, ("lance",))
            self.assertEqual(probe.call_count, len(stage.CONNECTOR_ROLES))

    def test_selected_catalog_and_lance_install_replays_final_co_resident_roles(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        library = self.home / "lib"
        closure = [self.home / "lance.jar"]
        selected = ("iceberg", "paimon", "lance")
        evidence = []
        with patch.object(stage, "qualify_catalog_roles", side_effect=lambda *args, **kwargs: evidence.append(
                ("catalogs", args[2], kwargs["install"]))), \
                patch.object(stage, "lance_runtime_closure", return_value=closure), \
                patch.object(stage, "install_isolated_lance_role", side_effect=lambda role, *_: evidence.append(role)), \
                patch.object(stage, "verify_installed_isolated_roles", side_effect=lambda *args: evidence.append(
                    ("final", args[2]))):
            stage.install_selected_connector_roles(self.home, library, selected)
        self.assertEqual([("catalogs", [(stage.ICEBERG_MODULE, "iceberg"), (stage.PAIMON_MODULE, "paimon")], True),
                          *stage.ROLES, ("final", selected)], evidence)

    def test_private_lance_install_probes_filesystems_from_each_final_launcher_manifest(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        dependency = self.home / "private.jar"
        dependency.write_bytes(b"plugin dependency")
        application = self.package(stage.LANCE_MODULE, "pangrova-connector-lance", [dependency])
        library = self.home / "lib"
        expected = []
        for role in stage.ROLES:
            directory = library / role
            directory.mkdir(parents=True)
            host = [f"{role}.jar", "filesystem-s3.jar", "filesystem-oss.jar"]
            for name in host:
                (directory / name).touch()
            (directory / application.name).write_bytes(application.read_bytes())
            (directory / "classpath.list").write_text("\n".join([host[0], application.name, *host[1:]]) + "\n")
            expected.append(call(role, directory, host))
        with patch.object(stage, "probe_isolated_lance"), \
                patch.object(stage, "verify_filesystem_roles") as filesystems:
            stage.install_selected_connector_roles(self.home, library, ("lance",))
        self.assertEqual(filesystems.call_args_list, expected)

    def test_installed_lance_roles_are_consumed_by_the_ordered_launcher(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        private = self.home / "lance-private.jar"
        private.write_bytes(b"module runtime dependency")
        application = self.package(stage.LANCE_MODULE, "pangrova-connector-lance", [private])
        application.write_bytes(b"actual provider bytes")
        flat = self.home / "lib" / application.name
        flat.parent.mkdir(parents=True)
        flat.write_bytes(application.read_bytes())
        closure = stage.lance_runtime_closure(self.home)
        shared_manifest = self.home / "bundled-classpath.list"
        bundled_names = f"host.jar\n{application.name}\n"
        shared_manifest.write_text(bundled_names)
        for role in stage.CONNECTOR_ROLES:
            with self.subTest(role=role):
                directory = self.home / "lib" / role
                directory.mkdir()
                (directory / "host.jar").write_bytes(b"host role")
                (directory / application.name).write_bytes(application.read_bytes())
                os.link(shared_manifest, directory / "classpath.list")
                with patch.object(stage, "probe_isolated_lance") as probe:
                    root = stage.install_isolated_lance_role(role, directory, closure)
                artifact = root / "lance" / application.name
                probe.assert_called_once_with(role, directory.resolve(), ["host.jar"], root, artifact)
                self.assertEqual(artifact.read_bytes(), application.read_bytes())
                self.assertEqual((root / "lance" / private.name).read_bytes(), private.read_bytes())
                self.assertFalse((directory / application.name).exists())
                result = self.resolve(role)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.strip(), str(directory / "host.jar"))
        self.assertEqual(flat.read_bytes(), application.read_bytes())
        self.assertEqual(shared_manifest.read_text(), bundled_names)
        with patch.object(stage, "probe_isolated_lance") as replay, \
                patch.object(stage, "verify_filesystem_roles") as filesystems:
            stage.verify_installed_isolated_roles(self.home, self.home / "lib", ("lance",))
        self.assertEqual(filesystems.call_args_list, [
            call(role, self.home / "lib" / role, ["host.jar"]) for role in stage.CONNECTOR_ROLES])
        self.assertEqual([call.args[0] for call in replay.call_args_list], list(stage.CONNECTOR_ROLES))

    def test_stager_checks_binary_contents_even_under_unrelated_artifact_names(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        for role, member in (
            ("coordinator", "org/pangrova/worker/jni/NativeRuntime.class"),
            ("coordinator", "META-INF/native/linux/aarch64/libpangrova_native.so"),
            ("worker", "META-INF/versions/17/org/pangrova/planner/analysis/SqlCompiler.class"),
        ):
            with self.subTest(role=role, member=member):
                unrelated = self.home / "shared-dependency.jar"
                with ZipFile(unrelated, "w") as jar:
                    jar.writestr(member, b"")
                with self.assertRaisesRegex(ValueError, "runtime"):
                    stage.check_contents(role, unrelated, self.home / "server.jar", stage.RoleContents())

    def test_stager_checks_ownership_across_all_jars_in_one_role(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        service = "META-INF/services/org.pangrova.example.Factory"

        def make_jar(name, module, members):
            path = self.home / name
            with ZipFile(path, "w") as jar:
                jar.writestr("META-INF/MANIFEST.MF",
                             "Manifest-Version: 1.0\r\nAutomatic-Module-Name: " + module + "\r\n\r\n")
                for entry, content in members.items():
                    jar.writestr(entry, content)
            return path

        first = make_jar("first.jar", "org.pangrova.\r\n first", {
            "org/pangrova/example/A.class": b"", "META-INF/versions/17/org/pangrova/example/A.class": b"",
            service: "example.Provider # selected factory\n"})
        for module, entries, message in (
                ("another", {"org/pangrova/example/B.class": b""}, "Conflicting runtime owners"),
                ("org.pangrova.first", {"org/pangrova/other/C.class": b""}, "Conflicting runtime owners"),
                ("another", {service: "example.Provider\n"}, "Duplicate standalone service"),
                ("", {"org/pangrova/other/C.class": b""}, "Automatic-Module-Name")):
            with self.subTest(entries=entries, module=module):
                contents = stage.RoleContents()
                stage.check_contents("standalone", first, self.home / "server.jar", contents)
                other = make_jar("other.jar", module, entries)
                with self.assertRaisesRegex(ValueError, message):
                    stage.check_contents("standalone", other, self.home / "server.jar", contents)

    def test_stager_uses_the_checked_in_official_release_cohort(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        release = stage.IcebergRelease(ROOT)
        self.assertEqual(9, len(release.required))
        self.assertEqual(10, len(release.digests))
        release.require_runtime("worker", release.required | {release.oss_sdk})
        release.require_runtime("coordinator", release.digests.keys() | {release.oss_sdk})
        incomplete = release.required - {next(name for name in release.required if name.startswith("iceberg-core-"))}
        with self.assertRaisesRegex(ValueError, "missing=.*iceberg-core"):
            release.require_runtime("worker", incomplete | {release.oss_sdk})
        with self.assertRaisesRegex(ValueError, "unexpected=.*iceberg-core"):
            release.require_runtime("worker", release.required | {"iceberg-core-other.jar", release.oss_sdk})

    def test_stager_checks_the_actual_copied_iceberg_bytes(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        # Small fixture lock tests the staging mechanism, not the publisher's
        # release identity. The checked-in lock has a separate real Maven gate.
        version = "fixture-1"
        (self.home / "pom.xml").write_text(
            "<project><properties><iceberg.version>" + version
            + "</iceberg.version><iceberg-oss-sdk.version>fixture-oss</iceberg-oss-sdk.version></properties></project>")
        lock = self.home / ".pangrova/scripts/iceberg-release.sha512"
        lock.parent.mkdir(parents=True)
        staged = self.home / "staged"
        staged.mkdir()
        lines = []
        for module in ("api", "core", "common", "bundled-guava", "aws", "aliyun", "parquet", "orc", "data"):
            artifact = staged / f"iceberg-{module}-{version}.jar"
            with ZipFile(artifact, "w") as jar:
                jar.writestr("fixture.txt", module)
            lines.append(f"{hashlib.sha512(artifact.read_bytes()).hexdigest()}  "
                         f"org/apache/iceberg/iceberg-{module}/{version}/{artifact.name}")
        lock.write_text("\n".join(lines) + "\n")
        release = stage.IcebergRelease(self.home)
        release.require_runtime("standalone", {path.name for path in staged.iterdir()} | {release.oss_sdk})
        for artifact in staged.iterdir():
            release.verify("standalone", artifact)
        # An ordinary wrong package file must not be accepted as the locked
        # release just because its filename is correct.
        wrong = staged / f"iceberg-core-{version}.jar"
        with ZipFile(wrong, "w") as jar:
            jar.writestr("fixture.txt", "different artifact")
        with self.assertRaisesRegex(ValueError, "publisher checksum mismatch"):
            release.verify("standalone", wrong)
        lock.write_text("\n".join(lines + [lines[0]]) + "\n")
        with self.assertRaisesRegex(ValueError, "Duplicate Iceberg checksum"):
            stage.IcebergRelease(self.home)

    def test_retired_storage_dependencies_are_rejected_by_role_launchers(self):
        lib = self.home / "lib/coordinator"
        lib.mkdir(parents=True)
        (lib / "host.jar").touch()
        retired_jars = (
            "postgresql-42.7.4.jar",
            "pgjdbc-42.7.4.jar",
            "HikariCP-6.2.1.jar",
            "flyway-core-10.0.0.jar",
            "pangrova-metastore-table-postgresql-1.0.0.jar",
            "pangrova-metastore-query-jdbc-1.0.0.jar",
            "pangrova-metastore-migrations-1.0.0.jar",
            "pangrova-persistence-table-1.0.0.jar",
        )
        for retired in retired_jars:
            with self.subTest(retired=retired):
                jar = lib / retired
                jar.touch()
                (lib / "classpath.list").write_text(f"host.jar\n{retired}\n")
                result = self.resolve("coordinator")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Retired internal storage dependency", result.stderr)
                self.assertEqual(result.stdout, "")
                jar.unlink()
        dependency_dir = self.home / "maven home"
        for path in lib.iterdir():
            path.unlink()
        lib.rmdir()
        dependency_dir.mkdir()
        retired_dependency = dependency_dir / "postgresql-42.7.4.jar"
        retired_dependency.touch()
        self.package("pangrova-server/pangrova-server-coordinator",
                     "pangrova-server-coordinator", [retired_dependency])
        result = self.resolve("coordinator")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Retired internal storage dependency", result.stderr)

    def test_staged_roles_reject_retired_storage_packages_and_jars(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        source = self.home / "staged.jar"
        for member in (
                "org/postgresql/Driver.class",
                "org/postgresql/core/PGConnection.class",
                "com/zaxxer/hikari/HikariPool.class",
                "org/flywaydb/core/Flyway.class",
                "META-INF/pangrova/schema-migrations.tsv",
                "META-INF/versions/17/org/postgresql/Driver.class",
                "org/pangrova/persistence/jdbc/RetiredStore.class",
                "org/pangrova/persistence/table/postgresql/RetiredStore.class"):
            with self.subTest(member=member), self.assertRaisesRegex(ValueError, "Retired internal storage"):
                stage.host_member("worker", source, member)
        for allowed in ("org/pangrova/worker/Worker.class",
                        "META-INF/services/java.sql.Driver",
                        "META-INF/services/org.pangrova.connector.api.plugin.ConnectorFactory"):
            self.assertEqual(allowed, stage.host_member("worker", source, allowed))
        for jar_name in ("postgresql-42.7.4.jar", "pgjdbc-42.7.4.jar", "HikariCP-6.2.1.jar",
                         "flyway-core-10.0.0.jar",
                         "pangrova-metastore-table-postgresql-1.0.0.jar",
                         "pangrova-metastore-query-jdbc-1.0.0.jar",
                         "pangrova-metastore-migrations-1.0.0.jar",
                         "pangrova-persistence-table-1.0.0.jar"):
            with self.subTest(jar=jar_name), self.assertRaisesRegex(
                    ValueError, "Retired internal storage dependency"):
                stage.reject_retired_dependency("worker", jar_name)
        for jar_name in ("pangrova-metastore-client-1.0.0.jar",
                         "pangrova-connector-iceberg-1.0.0.jar",
                         "pangrova-metastore-query-memory-1.0.0.jar"):
            stage.reject_retired_dependency("worker", jar_name)
        project = self.home / "project"
        target = project / "pangrova-shuffle/pangrova-shuffle-service/target"
        target.mkdir(parents=True)
        executable = target / "pangrova-shuffle-service-1.0.0-exec.jar"
        with ZipFile(executable, "w") as jar:
            jar.writestr("org/postgresql/Driver.class", b"")
        with self.assertRaisesRegex(ValueError, "Retired internal storage"):
            stage.inspect_executables(project)
        with ZipFile(executable, "w") as jar:
            jar.writestr("org/pangrova/shuffle/deployment/PangrovaShuffleServer.class", b"")
        stage.inspect_executables(project)

    def test_optional_iceberg_jdbc_stays_in_the_private_plugin_inventory(self):
        spec = importlib.util.spec_from_file_location("stage", ROOT / "deploy/docker/stage-role-classpaths.py")
        stage = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stage)
        driver = self.home / "postgresql-fixture.jar"
        with ZipFile(driver, "w") as jar:
            jar.writestr("fixture.txt", b"placeholder dependency, no executable driver")
        application = self.package(stage.ICEBERG_MODULE, "pangrova-connector-iceberg", [driver])
        application.write_bytes(b"placeholder Iceberg provider")
        closure = stage.connector_runtime_closure(self.home, stage.ICEBERG_MODULE, "iceberg")
        self.assertEqual([application, driver], closure)
        applications = [(application, "Iceberg")]
        for role in stage.CONNECTOR_ROLES:
            with self.subTest(role=role):
                directory = self.home / "lib" / role
                directory.mkdir(parents=True)
                host = directory / "host.jar"
                host.touch()
                (directory / application.name).write_bytes(application.read_bytes())
                (directory / "classpath.list").write_text(f"{host.name}\n{application.name}\n")
                names = stage.connector_role_host(role, directory, applications)
                plugin = stage.stage_connector_plugin(directory / "plugins", closure, "iceberg").parent
                stage.install_connector_role_inventory(directory, names, applications)
                stage.verify_installed_connector_runtime(role, "iceberg", plugin, closure)
                self.assertEqual(driver.read_bytes(), (plugin / driver.name).read_bytes())
                self.assertFalse((directory / driver.name).exists())
                result = self.resolve(role)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(str(host), result.stdout.strip())

    def test_unbuilt_role_fails_with_actionable_build_command(self):
        result = self.resolve('coordinator')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('pangrova-server/pangrova-server-coordinator', result.stderr)


if __name__ == '__main__':
    unittest.main()
