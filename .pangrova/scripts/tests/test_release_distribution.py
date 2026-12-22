"""Exercise release artifact contracts with small synthetic fixtures, not production binaries."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location(
    "package_release", ROOT / "deploy/release/package-release.py")
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)
SOURCE = "c" * 40
TAG = "v1.2.3-rc1"
VERSION = "1.2.3-SNAPSHOT"


def native_header(classifier):
    system, _, _, machine = release.PLATFORMS[classifier]
    header = bytearray(64)
    if system == "linux":
        header[:6] = b"\x7fELF\x02\x01"
        struct.pack_into("<HH", header, 16, 3, machine)
    else:
        header[:4] = b"\xcf\xfa\xed\xfe"
        struct.pack_into("<III", header, 4, machine, 0, 6)
    return bytes(header)


def native_member(classifier):
    system, arch, ext, _ = release.PLATFORMS[classifier]
    return f"META-INF/native/{system}/{arch}/libpangrova_native.{ext}"


class ReleaseDistributionTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_release_version_exact_non_snapshot_and_prerelease(self):
        self.assertEqual("1.2.3", release.validate_release_version("v1.2.3", "1.2.3"))
        self.assertEqual("1.2.3-rc1", release.validate_release_version(TAG, TAG[1:]))

    def test_release_version_mismatch_and_snapshot_rejected(self):
        for tag, maven in (("v1.2.4", "1.2.3"), ("v1.2.3-SNAPSHOT", VERSION),
                           (TAG, VERSION), ("v1.2.3-snapshot", "1.2.3-snapshot")):
            with self.subTest(tag=tag, maven=maven):
                with self.assertRaisesRegex(ValueError, "non-SNAPSHOT"):
                    release.validate_release_version(tag, maven)

    def test_manual_candidate_is_explicit_and_tag_shaped(self):
        self.assertEqual(TAG[1:], release.validate_release_version(TAG, VERSION, candidate=True))
        with self.assertRaisesRegex(ValueError, "v-prefixed"):
            release.validate_release_version("candidate-1", VERSION, candidate=True)
        with self.assertRaisesRegex(ValueError, "non-SNAPSHOT"):
            release.validate_release_version(TAG, VERSION)

    def test_published_roles_require_all_private_connectors_on_every_platform(self):
        self.assertEqual(release.ISOLATABLE_CONNECTORS, release.release_connector_layout(False, ()))
        with self.assertRaisesRegex(ValueError, "candidate packaging"):
            release.release_connector_layout(False, ("iceberg",))
        docker = (ROOT / "deploy/docker/Dockerfile").read_text()
        self.assertIn("package-release.py stage-docker-roles --project . --distribution /dist", docker)
        self.assertNotIn("ISOLATED_CONNECTOR_CANDIDATE", docker)
        self.assertNotIn("python3 deploy/docker/stage-role-classpaths.py", docker)
        version = TAG[1:]
        with patch.object(sys.modules[__name__], "VERSION", version):
            artifacts = self.aggregate_fixture(release.ISOLATABLE_CONNECTORS, mode="publish")
            release.collect(artifacts, self.root / "published", TAG, SOURCE, 10, 2, version)
            for platform_name in release.PLATFORMS:
                descriptor = self.root / "published" / f"pangrova-{version}-{platform_name}.json"
                result = json.loads(descriptor.read_text())
                self.assertEqual(list(release.ISOLATABLE_CONNECTORS), result["isolatedConnectors"])
                self.assertEqual(result["isolatedConnectors"],
                                 result["verification"]["isolatedConnectorRolesVerified"])
            descriptor = next(artifacts.glob("release-dist-*/*.json"))
            changed = json.loads(descriptor.read_text())
            changed["isolatedConnectors"].remove("paimon")
            descriptor.write_text(json.dumps(changed))
            with self.assertRaisesRegex(ValueError, "isolated connector selection differs"):
                release.collect(artifacts, self.root / "invalid", TAG, SOURCE, 10, 2, version)

    def test_runtime_manifest_commits_each_private_jar_in_role_order(self):
        freeze = importlib.util.spec_from_file_location("freeze_runtime", ROOT / "deploy/docker/freeze-runtime.py")
        runtime = importlib.util.module_from_spec(freeze)
        freeze.loader.exec_module(runtime)
        root = self.root / "stage"
        entry = native_member("linux-x86_64")
        raw = self.root / "library.so"
        raw.write_bytes(b"native")
        bundle = "runtime.jar"
        expected = []

        def jar(relative):
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            with ZipFile(path, "w") as archive:
                archive.writestr(entry if path.name == bundle else "provider", raw.read_bytes())
            expected.append(relative)

        jar("cli/main.jar")
        jar("lib/" + bundle)
        for role in release.ROLE_MAINS:
            parent = "lib/" + role + "/"
            (root / parent).mkdir()
            (root / parent / "classpath.list").write_text("host.jar\n")
            expected.append(parent + "classpath.list")
            jar(parent + "host.jar")
            for name in release.ISOLATABLE_CONNECTORS:
                jar(parent + f"plugins/{name}/pangrova-connector-{name}-1.jar")
        jar("shuffle/service.jar")
        self.assertEqual(release.sha256(raw), runtime.freeze(root, True, bundle, entry, raw))
        self.assertEqual([release.sha256(root / p) + "  " + p for p in expected],
                         (root / "runtime.sha256").read_text().splitlines())
        (root / "lib/worker/plugins/paimon/pangrova-connector-paimon-1.jar").unlink()
        with self.assertRaisesRegex(SystemExit, "invalid runtime jars"):
            runtime.freeze(root, True, bundle, entry, raw)

    def test_explicit_candidate_isolated_layout_uses_canonical_stage_flags(self):
        project = self.root / "project"
        library = self.root / "lib"
        selected = release.isolated_connector_selection(True, ("paimon", "iceberg"))
        self.assertEqual(("iceberg", "paimon"), selected)
        self.assertEqual([sys.executable, str(project / "deploy/docker/stage-role-classpaths.py"),
                          str(project), str(library), "--install-isolated-iceberg", "--install-isolated-paimon"],
                         release.role_stage_command(project, library, selected))
        self.assertEqual([sys.executable, str(project / "deploy/docker/stage-role-classpaths.py"),
                          str(project), str(library), "--verify-installed-isolated-connector", "iceberg",
                          "--verify-installed-isolated-connector", "paimon"],
                         release.role_replay_command(project, library, selected))
        self.assertEqual(release.role_stage_command(project, library, ()),
                         release.role_stage_command(project, library, release.isolated_connector_selection(False, ())))
        distribution = self.root / "distribution"
        distribution.mkdir()
        release.write_isolated_connector_instructions(distribution, selected)
        instructions = (distribution / "ISOLATED-CONNECTORS.md").read_text()
        self.assertIn("Selected private connectors: iceberg, paimon.", instructions)
        for role in release.ROLE_MAINS:
            self.assertIn(f"<distribution>/lib/{role}/plugins", instructions)
        default = self.root / "default"
        default.mkdir()
        release.write_isolated_connector_instructions(default, ())
        self.assertEqual([], list(default.iterdir()))

    def test_isolated_candidate_role_configuration_is_relocatable_and_bundle_defaults_unchanged(self):
        distribution = self.root / "stage"
        (distribution / "etc").mkdir(parents=True)
        originals = {}
        for role in release.ROLE_MAINS:
            source = ROOT / "etc" / f"{role}.yml"
            path = distribution / "etc" / source.name
            shutil.copyfile(source, path)
            originals[role] = path.read_bytes()
            (distribution / "lib" / role / "plugins" / "iceberg").mkdir(parents=True)

        release.configure_isolated_connector_roles(distribution, ())
        for role in release.ROLE_MAINS:
            self.assertEqual(originals[role], (distribution / "etc" / f"{role}.yml").read_bytes())

        release.configure_isolated_connector_roles(distribution, ("iceberg",))
        extracted = self.root / "relocated candidate with spaces"
        distribution.rename(extracted)
        release.require_isolated_connector_roles(extracted)
        for role in release.ROLE_MAINS:
            data = (extracted / "etc" / f"{role}.yml").read_bytes()
            self.assertTrue(data.startswith(originals[role]))
            self.assertTrue(data.endswith(
                (f'connector:\n  plugin-directory: "${{PANGROVA_HOME}}/lib/{role}/plugins"\n').encode()))
            self.assertNotIn(str(distribution).encode(), data)

    def test_docker_stages_all_roles_and_uses_container_configuration(self):
        distribution = self.root / "container candidate"
        shutil.copytree(ROOT / "etc", distribution / "config")
        originals = {role: (distribution / "config" / f"{role}.yml").read_bytes()
                     for role in release.ROLE_MAINS}
        for role in release.ROLE_MAINS:
            (distribution / "lib" / role / "plugins").mkdir(parents=True)

        # Applying an empty local selection must preserve the source templates.
        release.configure_isolated_connector_roles(distribution, (), configuration="config")
        for role, original in originals.items():
            self.assertEqual(original, (distribution / "config" / f"{role}.yml").read_bytes())
        project = self.root / "project"
        args = ["package-release.py", "stage-docker-roles", "--project", str(project),
                "--distribution", str(distribution)]
        with patch.object(sys, "argv", args), patch.object(release.subprocess, "run") as stage:
            release.main()
        stage.assert_called_once_with(
            release.role_stage_command(project.resolve(), distribution.resolve() / "lib",
                                       release.ISOLATABLE_CONNECTORS), check=True)
        release.require_isolated_connector_roles(distribution, configuration="config")
        self.assertFalse((distribution / "etc").exists())
        self.assertIn("Selected private connectors: iceberg, lance, paimon.",
                      (distribution / "ISOLATED-CONNECTORS.md").read_text())
        for role, original in originals.items():
            data = (distribution / "config" / f"{role}.yml").read_bytes()
            self.assertEqual(original + (b"" if original.endswith(b"\n") else b"\n")
                             + release.isolated_connector_template(role), data)
            self.assertEqual(original, (ROOT / "etc" / f"{role}.yml").read_bytes())

    def test_explicit_isolated_selection_cli_forwards_repeated_connectors(self):
        args = ["package-release.py", "assemble", "--project", str(self.root), "--classifier", "linux-x86_64",
                "--native-dir", str(self.root / "native"), "--bundle-dir", str(self.root / "bundle"),
                "--tag", TAG, "--candidate", "--source", SOURCE, "--run-id", "10", "--run-attempt", "2",
                "--output", str(self.root / "output"), "--isolated-connector", "paimon",
                "--isolated-connector", "iceberg"]
        with patch.object(sys, "argv", args), patch.object(release, "assemble") as assemble:
            release.main()
        self.assertEqual(assemble.call_args.args[-2:], (True, ["paimon", "iceberg"]))

    def test_all_isolated_candidate_selection_reaches_assembly_and_collection(self):
        # The manual Release workflow uses one selection for every platform and
        # collection. The set is defined by the packager, not copied into YAML.
        shared = ["--project", str(self.root), "--tag", TAG, "--candidate", "--source", SOURCE,
                  "--run-id", "10", "--run-attempt", "2", "--all-isolated-connectors"]
        args = ["package-release.py", "assemble", *shared, "--classifier", "linux-x86_64",
                "--native-dir", str(self.root / "native"), "--bundle-dir", str(self.root / "bundle"),
                "--output", str(self.root / "stage")]
        with patch.object(sys, "argv", args), patch.object(release, "assemble") as assemble:
            release.main()
        self.assertEqual((True, release.ISOLATABLE_CONNECTORS), assemble.call_args.args[-2:])

        artifacts = self.aggregate_fixture(release.ISOLATABLE_CONNECTORS)
        output = self.root / "all-layouts"
        args = ["package-release.py", "collect", *shared, "--artifact-root", str(artifacts),
                "--output", str(output)]
        with patch.object(sys, "argv", args), patch.object(release, "source_identity"), \
                patch.object(release, "version", return_value=VERSION):
            release.main()
        for platform_name in release.PLATFORMS:
            descriptor = json.loads((output / f"pangrova-{TAG[1:]}-{platform_name}.json").read_text())
            self.assertEqual(list(release.ISOLATABLE_CONNECTORS),
                             descriptor["verification"]["isolatedConnectorRolesVerified"])

    def test_collect_rejects_formal_version_mismatch_before_asset_io(self):
        with self.assertRaisesRegex(ValueError, "non-SNAPSHOT"):
            release.collect(self.root / "missing", self.root / "output", TAG, SOURCE, 10, 2, VERSION)
        self.assertFalse((self.root / "output").exists())

    def native_fixture(self, classifier, directory, qualified=False, content=None, members=None):
        directory.mkdir(parents=True, exist_ok=True)
        raw = directory / release.native_name(classifier, qualified)
        raw.write_bytes(content if content is not None else native_header(classifier))
        bundle = directory / f"pangrova-native-bundle-{VERSION}-{classifier}.jar"
        with ZipFile(bundle, "w") as jar:
            for name, data in (members if members is not None else
                               [(native_member(classifier), raw.read_bytes())]):
                jar.writestr(name, data)
        return raw, bundle

    def test_each_platform_checks_architecture_and_exact_classifier_bytes(self):
        for classifier in release.PLATFORMS:
            with self.subTest(classifier=classifier):
                raw, bundle = self.native_fixture(classifier, self.root / classifier)
                native_sha, bundle_sha = release.check_native(raw, bundle, classifier)
                self.assertEqual(hashlib.sha256(raw.read_bytes()).hexdigest(), native_sha)
                self.assertEqual(hashlib.sha256(bundle.read_bytes()).hexdigest(), bundle_sha)

    def test_wrong_machine_rejected_even_if_bundle_matches_raw(self):
        classifiers = list(release.PLATFORMS)
        for classifier, wrong in zip(classifiers, classifiers[1:] + classifiers[:1]):
            with self.subTest(classifier=classifier, wrong=wrong):
                raw, bundle = self.native_fixture(classifier, self.root / classifier,
                                                  content=native_header(wrong))
                with self.assertRaises(ValueError):
                    release.check_native(raw, bundle, classifier)

    def test_wrong_resource_extra_resource_and_wrong_payload_rejected(self):
        classifier = "linux-x86_64"
        actual = native_header(classifier)
        member = native_member(classifier)
        for index, members in enumerate((
                [(native_member("linux-aarch_64"), actual)],
                [(member, actual), (native_member("linux-aarch_64"), actual)],
                [(member, actual + b"changed")])):
            with self.subTest(members=members):
                raw, bundle = self.native_fixture(classifier, self.root / str(index), members=members)
                with self.assertRaises(ValueError):
                    release.check_native(raw, bundle, classifier)

    def distribution_fixture(self):
        classifier = "linux-x86_64"
        _, bundle = self.native_fixture(classifier, self.root / "native")
        distribution = self.root / "pangrova-1.2.3-rc1-linux-x86_64"
        flat = distribution / "lib"
        flat.mkdir(parents=True)
        shutil.copyfile(bundle, flat / bundle.name)
        for role in release.ROLE_MAINS:
            directory = flat / role
            directory.mkdir()
            entries = ["application.jar"]
            (directory / "application.jar").write_bytes(b"fixture")
            if role != "coordinator":
                shutil.copyfile(bundle, directory / bundle.name)
                entries.append(bundle.name)
            (directory / "classpath.list").write_text("\n".join(entries) + "\n")
        for name in ("bin/pangrova.sh", "bin/pangrova-coordinator.sh", "bin/pangrova-worker.sh",
                     "bin/pangrova-standalone.sh", "bin/pangrova-shuffle.sh", "bin/pangrova-cli.sh",
                     "bin/pangrova-classpath.sh", "bin/pangrova-java-options.sh", "etc/coordinator.yml", "etc/worker.yml",
                     "etc/standalone.yml", "etc/shuffle.yml.example", "LICENSE", "NOTICE"):
            path = distribution / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"fixture")
        return distribution, bundle.name, release.sha256(bundle)

    def test_archive_integrity_round_trip_and_content_change(self):
        distribution, bundle_name, bundle_sha = self.distribution_fixture()
        metadata = {"bundle": {"name": bundle_name, "sha256": bundle_sha}}
        (distribution / "release-provenance.json").write_text(json.dumps(metadata))
        (distribution / "SHA256SUMS").write_text(release.files_manifest(distribution))
        first, second = self.root / "first.tar.gz", self.root / "second.tar.gz"
        release.create_archive(distribution, first, 123)
        release.create_archive(distribution, second, 123)
        self.assertEqual(release.sha256(first), release.sha256(second))
        # Synthetic role fixtures do not contain real Java classes. Only the
        # payload/manifest and archive extraction contracts are exercised here.
        release.verify_archive(first, distribution.name, metadata, run_probes=False)
        (distribution / "etc/worker.yml").write_bytes(b"changed")
        invalid = self.root / "invalid.tar.gz"
        release.create_archive(distribution, invalid, 123)
        with self.assertRaisesRegex(ValueError, "content differs"):
            release.verify_archive(invalid, distribution.name, metadata, run_probes=False)

    def test_extracted_private_candidate_verifies_runtime_configuration_and_replays_installed_roles(self):
        distribution, bundle_name, bundle_sha = self.distribution_fixture()
        for role in release.ROLE_MAINS:
            (distribution / "lib" / role / "plugins").mkdir()
        selected = release.ISOLATABLE_CONNECTORS
        release.configure_isolated_connector_roles(distribution, selected)
        metadata = {"bundle": {"name": bundle_name, "sha256": bundle_sha},
                    "isolatedConnectors": list(selected)}
        (distribution / "release-provenance.json").write_text(json.dumps(metadata))
        (distribution / "SHA256SUMS").write_text(release.files_manifest(distribution))
        archive = self.root / "private.tar.gz"
        release.create_archive(distribution, archive, 123)
        # Synthetic archive fixture: assert orchestration and extracted inputs.
        # The original compiled packaging fixture and actual private SDK role
        # qualification independently exercise the Java entry points.
        project = self.root / "project"
        with patch.object(release, "verify_runtime") as runtime, patch.object(release.subprocess, "run") as replay:
            release.verify_archive(archive, distribution.name, metadata, project=project)
        extracted, observed = runtime.call_args.args
        self.assertEqual(list(selected), observed)
        replay.assert_called_once_with(release.role_replay_command(project, extracted / "lib", selected), check=True)

    def test_exact_role_classpath_and_classifier_are_mandatory(self):
        distribution, bundle_name, bundle_sha = self.distribution_fixture()
        release.validate_distribution(distribution, bundle_name, bundle_sha)
        worker = distribution / "lib/worker"
        (worker / bundle_name).write_bytes(b"wrong bundle")
        with self.assertRaisesRegex(ValueError, "exact tested"):
            release.validate_distribution(distribution, bundle_name, bundle_sha)
        shutil.copyfile(distribution / "lib" / bundle_name, worker / bundle_name)
        (worker / "unlisted.jar").touch()
        with self.assertRaisesRegex(ValueError, "packaged role closure"):
            release.validate_distribution(distribution, bundle_name, bundle_sha)

    def aggregate_fixture(self, isolated_connectors=(), mode="candidate"):
        artifacts = self.root / "artifacts"
        for classifier in release.PLATFORMS:
            directory = artifacts / f"release-dist-{classifier}"
            raw, bundle = self.native_fixture(classifier, directory, qualified=True)
            name = f"pangrova-{TAG[1:]}-{classifier}"
            metadata = {
                "sourceCommit": SOURCE, "releaseTag": TAG, "mavenVersion": VERSION,
                "releaseMode": mode,
                "classifier": classifier, "ciRunId": 10, "ciRunAttempt": 2,
                "nativeOrigin": "same-run-ci-native" if classifier.startswith("osx-")
                else "same-source-linux-production-build",
                "native": {"name": raw.name, "sha256": release.sha256(raw)},
                "bundle": {"name": bundle.name, "sha256": release.sha256(bundle)},
            }
            if isolated_connectors:
                metadata["isolatedConnectors"] = list(isolated_connectors)
            stage = self.root / name
            stage.mkdir()
            (stage / "release-provenance.json").write_text(json.dumps(metadata))
            archive = directory / (name + ".tar.gz")
            release.create_archive(stage, archive, 123)
            metadata["archive"] = {"name": archive.name, "sha256": release.sha256(archive)}
            # Fixture for already-verified platform receipt; actual platform
            # assembly runs native loading and class probes, never this stub.
            metadata["verification"] = {
                "archiveExtracted": True, "roleEntryPointsLoaded": True, "workerNativeLoaded": True}
            if isolated_connectors:
                metadata["verification"]["isolatedConnectorRolesVerified"] = list(isolated_connectors)
            (directory / (name + ".json")).write_text(json.dumps(metadata))
        return artifacts

    def test_complete_aggregate_has_unique_platform_assets_and_manifest(self):
        artifacts = self.aggregate_fixture()
        output = self.root / "output"
        release.collect(artifacts, output, TAG, SOURCE, 10, 2, VERSION, candidate=True)
        self.assertEqual(17, len(list(output.iterdir())))
        checksums = (output / "SHA256SUMS").read_text().splitlines()
        self.assertEqual(16, len(checksums))
        for line in checksums:
            digest, name = line.split("  ", 1)
            self.assertEqual(digest, release.sha256(output / name))
        for classifier in release.PLATFORMS:
            self.assertTrue((output / release.native_name(classifier, True)).is_file())

    def test_complete_candidate_aggregate_preserves_selected_layout(self):
        artifacts = self.aggregate_fixture(("iceberg", "paimon"))
        output = self.root / "isolated-output"
        release.collect(artifacts, output, TAG, SOURCE, 10, 2, VERSION, candidate=True,
                        isolated_connectors=("paimon", "iceberg"))
        self.assertEqual(17, len(list(output.iterdir())))
        for classifier in release.PLATFORMS:
            name = f"pangrova-{TAG[1:]}-{classifier}"
            metadata = json.loads((output / (name + ".json")).read_text())
            self.assertEqual(["iceberg", "paimon"], metadata["isolatedConnectors"])
            self.assertEqual(["iceberg", "paimon"], metadata["verification"]["isolatedConnectorRolesVerified"])
            with tarfile.open(output / (name + ".tar.gz")) as archive:
                with archive.extractfile(name + "/release-provenance.json") as inner:
                    self.assertEqual(["iceberg", "paimon"], json.load(inner)["isolatedConnectors"])

    def test_missing_platform_and_wrong_attempt_fail_collection(self):
        artifacts = self.aggregate_fixture()
        with self.assertRaisesRegex(ValueError, "identity mismatch"):
            release.collect(artifacts, self.root / "wrong-attempt", TAG, SOURCE, 10, 3, VERSION, candidate=True)
        shutil.rmtree(artifacts / "release-dist-osx-aarch_64")
        with self.assertRaisesRegex(ValueError, "one release distribution"):
            release.collect(artifacts, self.root / "missing-platform", TAG, SOURCE, 10, 2, VERSION, candidate=True)

    def test_tampered_asset_or_inner_provenance_fails_collection(self):
        artifacts = self.aggregate_fixture()
        directory = artifacts / "release-dist-linux-x86_64"
        raw = directory / release.native_name("linux-x86_64", True)
        raw.write_bytes(raw.read_bytes() + b"changed")
        with self.assertRaisesRegex(ValueError, "asset identity mismatch"):
            release.collect(artifacts, self.root / "changed", TAG, SOURCE, 10, 2, VERSION, candidate=True)
        raw.write_bytes(native_header("linux-x86_64"))
        name = f"pangrova-{TAG[1:]}-linux-x86_64"
        descriptor = directory / (name + ".json")
        metadata = json.loads(descriptor.read_text())
        metadata["sourceCommit"] = "d" * 40
        descriptor.write_text(json.dumps(metadata))
        with self.assertRaisesRegex(ValueError, "Internal archive provenance mismatch"):
            release.collect(artifacts, self.root / "inner-mismatch", TAG, "d" * 40, 10, 2, VERSION, candidate=True)

    def test_assemble_compiled_archive_and_load_native_fixture_from_clean_extraction(self):
        system = {"darwin": "osx", "linux": "linux"}.get(sys.platform)
        arch = {"arm64": "aarch_64", "aarch64": "aarch_64", "x86_64": "x86_64"}.get(platform.machine())
        classifier = f"{system}-{arch}"
        if classifier not in release.PLATFORMS:
            self.skipTest(f"No release classifier for {sys.platform} {platform.machine()}")
        # This exercises the real packaging entry point, JDK and dynamic loader
        # with tiny compile-time fixtures; it is not a Pangrova SQL workload.
        project = self.root / "project"
        project.mkdir()
        for tree in ("bin", "etc"):
            shutil.copytree(ROOT / tree, project / tree)
        (project / "deploy/docker").mkdir(parents=True)
        shutil.copyfile(ROOT / "deploy/docker/stage-role-classpaths.py",
                        project / "deploy/docker/stage-role-classpaths.py")
        for name in ("LICENSE", "NOTICE"):
            shutil.copyfile(ROOT / name, project / name)
        # Synthetic Iceberg package inputs and lock are intentionally local to
        # this compiled packaging fixture; real publisher bytes are qualified
        # by the independent official Maven release gate.
        iceberg_version = "fixture-1"
        iceberg_dependencies = []
        iceberg_lock = project / ".pangrova/scripts/iceberg-release.sha512"
        iceberg_lock.parent.mkdir(parents=True)
        lock_lines = []
        for module in ("api", "core", "common", "bundled-guava", "aws", "aliyun", "data", "parquet", "orc"):
            artifact = self.root / f"iceberg-{module}-{iceberg_version}.jar"
            with ZipFile(artifact, "w") as archive:
                archive.writestr("fixture.txt", module)
            iceberg_dependencies.append(artifact)
            lock_lines.append(f"{hashlib.sha512(artifact.read_bytes()).hexdigest()}  "
                              f"org/apache/iceberg/iceberg-{module}/{iceberg_version}/{artifact.name}")
        iceberg_lock.write_text("\n".join(lock_lines) + "\n")
        oss_sdk = self.root / "aliyun-sdk-oss-fixture-oss.jar"
        with ZipFile(oss_sdk, "w") as archive:
            archive.writestr("fixture.txt", "official OSS client fixture")
        iceberg_dependencies.append(oss_sdk)
        (project / "pom.xml").write_text(
            f'<project xmlns="http://maven.apache.org/POM/4.0.0"><version>{VERSION}</version>'
            f'<properties><iceberg.version>{iceberg_version}</iceberg.version>'
            '<iceberg-oss-sdk.version>fixture-oss</iceberg-oss-sdk.version></properties></project>')
        subprocess.run(["git", "init", "-q", project], check=True)
        subprocess.run(["git", "-C", project, "add", "."], check=True)
        subprocess.run(["git", "-C", project, "-c", "user.name=Fixture", "-c",
                        "user.email=fixture@example.invalid", "commit", "-qm", "fixture"], check=True)
        commit = subprocess.check_output(["git", "-C", project, "rev-parse", "HEAD"], text=True).strip()

        java_sources = self.root / "sources"
        classes = self.root / "classes"
        classes.mkdir()
        sources = []
        for main in (*release.ROLE_MAINS.values(), release.CLI_MAIN, release.SHUFFLE_MAIN):
            package, name = main.rsplit(".", 1)
            source = java_sources / package.replace(".", "/") / (name + ".java")
            source.parent.mkdir(parents=True, exist_ok=True)
            source.write_text(
                f"package {package}; public class {name} {{ public static void main(String[] args) {{}} }}")
            sources.append(source)
        loader = java_sources / "org/pangrova/worker/jni/NativeLibraryLoader.java"
        loader.parent.mkdir(parents=True, exist_ok=True)
        loader.write_text("""package org.pangrova.worker.jni;
public class NativeLibraryLoader {
    public static void load() throws Exception {
        var target = java.nio.file.Files.createTempFile("fixture-native", "LIB_SUFFIX");
        target.toFile().deleteOnExit();
        try (var input = NativeLibraryLoader.class.getClassLoader().getResourceAsStream(
                "NATIVE_ENTRY")) {
            if (input == null) throw new IllegalStateException("Missing fixture Native resource");
            java.nio.file.Files.copy(input, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
        System.load(target.toString());
        var jar = java.nio.file.Path.of(NativeLibraryLoader.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI());
        var role = jar.getParent().getFileName().toString();
        java.nio.file.Files.write(java.nio.file.Path.of(System.getenv("FIXTURE_NATIVE_LOADS")),
                java.util.List.of(role), java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
    }
}
""".replace("NATIVE_ENTRY", native_member(classifier))
                          .replace("LIB_SUFFIX", "." + release.PLATFORMS[classifier][2]))
        sources.append(loader)

        # Small compile-time connector stand-ins exercise the packaging probe
        # with the real JVM ServiceLoader and separate JAR origins. They do not
        # substitute for the actual production ConnectorPluginInventory tests.
        def source_for(class_name, body):
            package, name = class_name.rsplit(".", 1)
            source = java_sources / package.replace(".", "/") / (name + ".java")
            source.parent.mkdir(parents=True, exist_ok=True)
            source.write_text(f"package {package};\n{body}\n")
            sources.append(source)

        role_type = "org.pangrova.connector.api.enums.ConnectorRole"
        factory_type = "org.pangrova.connector.api.plugin.ConnectorFactory"
        inventory_type = "org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory"
        contract_type = "org.pangrova.connector.api.plugin.ConnectorServiceDiscovery"
        contracts_type = "org.pangrova.protocol.catalog.ConnectorServiceContracts"
        source_for(contract_type, "public interface ConnectorServiceDiscovery {}")
        source_for(contracts_type, """import org.pangrova.connector.api.plugin.ConnectorServiceDiscovery;
public enum ConnectorServiceContracts implements ConnectorServiceDiscovery { INSTANCE }
""")
        source_for(role_type, "public enum ConnectorRole { COORDINATOR, WORKER }")
        storage_contract = "org.pangrova.connector.api.metadata.ConnectorStorageContract"
        source_for(storage_contract, "public record ConnectorStorageContract(String provider) {}")
        source_for(factory_type, """import org.pangrova.connector.api.metadata.ConnectorStorageContract;
public interface ConnectorFactory {
    String getName();
    default ConnectorStorageContract storageContract() { return new ConnectorStorageContract(getName()); }
}""")
        source_for(inventory_type, """import java.nio.file.Path;
import java.util.Optional;
import java.util.ServiceLoader;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.plugin.ConnectorServiceDiscovery;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
public class ConnectorPluginInventory implements AutoCloseable {
    private final ClassLoader loader;
    private ConnectorPluginInventory(ClassLoader loader) { this.loader = loader; }
    public static ConnectorPluginInventory open(ClassLoader loader, ConnectorRole role, Optional<Path> root,
            ConnectorServiceDiscovery contracts) {
        if (contracts != ConnectorServiceContracts.INSTANCE) {
            throw new IllegalArgumentException("Expected canonical connector service contracts");
        }
        return new ConnectorPluginInventory(loader);
    }
    public ConnectorPluginInventory registry() { return this; }
    public ConnectorFactory require(String name) {
        for (ConnectorFactory factory : ServiceLoader.load(ConnectorFactory.class, loader)) {
            if (name.equals(factory.getName())) return factory;
        }
        throw new IllegalArgumentException("Missing fixture connector " + name);
    }
    public void close() { }
}
""")
        factory_classes = {}
        for provider in ("iceberg", "paimon", "lance"):
            class_name = provider.capitalize() + "ConnectorFactory"
            full_name = f"org.pangrova.connector.{provider}.{class_name}"
            source_for(full_name, f"public class {class_name} implements {factory_type} {{ "
                       f'public String getName() {{ return "{provider}"; }} }}')
            factory_classes[provider] = full_name
        policy = "org.pangrova.connector.runtime.enums.SharedPackagePolicy"
        classloader_factory = "org.pangrova.connector.runtime.classloader.DefaultConnectorClassLoaderFactory"
        source_for(policy, "public enum SharedPackagePolicy { NARROW }")
        source_for(classloader_factory, """import java.net.URL;
import java.net.URLClassLoader;
import java.util.Set;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;
public class DefaultConnectorClassLoaderFactory {
    public DefaultConnectorClassLoaderFactory(SharedPackagePolicy policy, Set<String> packages) { }
    public URLClassLoader createClassLoader(String name, URL[] urls, ClassLoader parent) {
        return new URLClassLoader(urls, parent);
    }
}""")
        storage_type = "org.pangrova.common.enums.StorageType"
        blob_factory = "org.pangrova.filesystem.api.blob.BlobStorageFactory"
        object_provider = "org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider"
        object_providers = "org.pangrova.filesystem.api.object.ObjectStoreProviders"
        source_for(storage_type, "public enum StorageType { S3, OSS, LOCAL }")
        source_for(blob_factory, """public interface BlobStorageFactory {
    int API_VERSION = 1;
    String providerId();
    int apiVersion();
    static BlobStorageFactory select(java.util.Map<String, String> configuration,
            Iterable<BlobStorageFactory> factories) {
        for (var factory : factories) {
            if (factory.providerId().equals(configuration.get("file.storage-backend"))) return factory;
        }
        throw new IllegalStateException("Fixture backend not found");
    }
}""")
        source_for(object_provider, """import org.pangrova.common.enums.StorageType;
public interface ObjectStoreAccessorProvider extends AutoCloseable {
    StorageType storageType();
    void close();
}""")
        source_for(object_providers, """import org.pangrova.common.enums.StorageType;
public class ObjectStoreProviders {
    public static ObjectStoreAccessorProvider open(StorageType type) {
        for (var provider : java.util.ServiceLoader.load(ObjectStoreAccessorProvider.class)) {
            if (provider.storageType() == type) return provider;
            provider.close();
        }
        throw new IllegalStateException("Fixture object provider not found");
    }
}""")
        filesystem_classes = {}
        for provider in ("local", "s3", "oss"):
            blob = f"{provider.capitalize()}BlobStorageFactory"
            accessor = f"{provider.capitalize()}ObjectStoreAccessorProvider"
            blob_class = f"org.pangrova.filesystem.{provider}.blob.{blob}"
            object_class = f"org.pangrova.filesystem.{provider}.object.{accessor}"
            source_for(blob_class, f"public class {blob} implements {blob_factory} {{ "
                       f'public String providerId() {{ return "{provider}"; }} '
                       "public int apiVersion() { return API_VERSION; } }")
            source_for(object_class, f"public class {accessor} implements {object_provider} {{ "
                       f"public {storage_type} storageType() {{ return {storage_type}.{provider.upper()}; }} "
                       "public void close() { } }")
            filesystem_classes[provider] = (blob_class, object_class)
        # The default archive fixture does not launch the private-role probe. Compile it
        # against the same inventory contract so signature changes fail before packaging.
        source_for("org.pangrova.config.YamlConfigLoader", """public class YamlConfigLoader {
    public static java.nio.file.Path load(java.nio.file.Path path) { return path; }
}""")
        source_for("org.pangrova.config.PangrovaConfiguration", """public class PangrovaConfiguration {
    public static java.nio.file.Path fromYamlWithEnvOverride(java.nio.file.Path path) { return path; }
}""")
        source_for("org.pangrova.config.constants.ConnectorOptions", """public class ConnectorOptions {
    public static java.util.Optional<java.nio.file.Path> pluginDirectory(java.nio.file.Path path) {
        return java.util.Optional.of(path);
    }
}""")
        probe = java_sources / "ReleaseRoleConfigurationProbe.java"
        probe.write_text(release.ROLE_CONFIGURATION_PROBE)
        sources.append(probe)
        javac = str(Path(os.environ["JAVA_HOME"]) / "bin/javac") if os.environ.get("JAVA_HOME") else "javac"
        subprocess.run([javac, "-d", classes, *sources], check=True, timeout=60)
        services = classes / "META-INF" / "services"
        services.mkdir(parents=True)
        (services / factory_type).write_text("\n".join(factory_classes.values()) + "\n")
        java = str(Path(os.environ["JAVA_HOME"]) / "bin/java") if os.environ.get("JAVA_HOME") else "java"
        plugins = self.root.resolve() / "lib" / "standalone" / "plugins"
        subprocess.run([java, "-cp", classes, probe.stem, "standalone", plugins, *factory_classes],
                       env=dict(os.environ, PANGROVA_HOME=str(self.root)), check=True, timeout=60)
        native_dir = self.root / "native"
        native_dir.mkdir()
        raw = native_dir / release.native_name(classifier)
        c_source = self.root / "fixture.c"
        c_source.write_text("int pangrova_fixture(void) { return 42; }\n")
        link_mode = "-dynamiclib" if system == "osx" else "-shared"
        subprocess.run(["cc", link_mode, "-fPIC", "-o", raw, c_source], check=True, timeout=60)

        def jar(path, module, main_classes=(), entries=()):
            with ZipFile(path, "w") as archive:
                archive.writestr("META-INF/MANIFEST.MF",
                                 f"Manifest-Version: 1.0\r\nAutomatic-Module-Name: {module}\r\n\r\n")
                for main in main_classes:
                    name = main.replace(".", "/") + ".class"
                    archive.write(classes / name, name)
                for name, source in entries:
                    archive.write(source, name)

        bundle_dir = self.root / "bundle"
        bundle_dir.mkdir()
        bundle = bundle_dir / f"pangrova-native-bundle-{VERSION}-{classifier}.jar"
        jar(bundle, "fixture.native", entries=[(native_member(classifier), raw)])
        common = self.root / "common-dependency.jar"
        jar(common, "fixture.common", [role_type, factory_type, storage_contract, inventory_type, contract_type,
                                       contracts_type, storage_type, policy, classloader_factory])
        filesystem_api = self.root / f"pangrova-filesystem-api-{VERSION}.jar"
        jar(filesystem_api, "fixture.filesystem.api", [blob_factory, object_provider, object_providers])
        filesystem_dependencies = {}
        for provider, (blob_class, object_class) in filesystem_classes.items():
            artifact = self.root / f"pangrova-filesystem-{provider}-{VERSION}.jar"
            blob_service = self.root / f"{provider}-blob.txt"
            blob_service.write_text(blob_class + "\n")
            object_service = self.root / f"{provider}-object.txt"
            object_service.write_text(object_class + "\n")
            jar(artifact, f"fixture.filesystem.{provider}", [blob_class, object_class],
                [("META-INF/services/" + blob_factory, blob_service),
                 ("META-INF/services/" + object_provider, object_service)])
            filesystem_dependencies[provider] = artifact
        connector_dependencies = []
        for provider, factory_class in factory_classes.items():
            artifact = self.root / f"pangrova-connector-{provider}-{VERSION}.jar"
            service = self.root / f"{provider}-factory.txt"
            service.write_text(factory_class + "\n")
            jar(artifact, f"fixture.connector.{provider}", [factory_class],
                [("META-INF/services/" + factory_type, service)])
            connector_dependencies.append(artifact)
        role_modules = {
            "coordinator": "pangrova-server/pangrova-server-coordinator",
            "worker": "pangrova-server/pangrova-server-worker",
            "standalone": "pangrova-standalone",
        }
        worker = None
        for role, module in role_modules.items():
            target = project / module / "target"
            properties = target / "maven-archiver"
            properties.mkdir(parents=True)
            artifact = Path(module).name
            (properties / "pom.properties").write_text(f"artifactId={artifact}\nversion={VERSION}\n")
            application = target / f"{artifact}-{VERSION}.jar"
            dependencies = [common, *iceberg_dependencies, *connector_dependencies, filesystem_api,
                            *(artifact for provider, artifact in filesystem_dependencies.items()
                              if role != "coordinator" or provider != "local")]
            main_classes = [release.ROLE_MAINS[role]]
            if role == "worker":
                main_classes.append(release.NATIVE_LOADER)
                dependencies.append(bundle)
                worker = application
            elif role == "standalone":
                dependencies.extend([worker, bundle])
            jar(application, f"fixture.{role}", main_classes)
            (target / "runtime-classpath.txt").write_text(os.pathsep.join(map(str, dependencies)))
        for module, artifact, main in (
                ("pangrova-client/pangrova-client-cli", "pangrova-client-cli", release.CLI_MAIN),
                ("pangrova-shuffle/pangrova-shuffle-service", "pangrova-shuffle-service", release.SHUFFLE_MAIN)):
            target = project / module / "target"
            target.mkdir(parents=True)
            jar(target / f"{artifact}-{VERSION}-exec.jar", f'fixture.{artifact.replace("-", "_")}', [main])
        output = self.root / "output"
        loads = self.root / "native-loads.txt"
        with patch.dict(os.environ, {"FIXTURE_NATIVE_LOADS": str(loads)}):
            release.assemble(project, TAG, commit, classifier, native_dir, bundle_dir, output, 10, 2,
                             candidate=True)
        self.assertCountEqual(loads.read_text().splitlines(), ["worker", "standalone"])
        name = f"pangrova-{TAG[1:]}-{classifier}"
        metadata = json.loads((output / (name + ".json")).read_text())
        self.assertEqual({"archiveExtracted": True, "roleEntryPointsLoaded": True, "workerNativeLoaded": True},
                         metadata["verification"])
        self.assertEqual(commit, metadata["sourceCommit"])
        archive = output / (name + ".tar.gz")
        self.assertEqual(metadata["archive"]["sha256"], release.sha256(archive))
        with tarfile.open(archive) as packaged:
            for role in ("standalone", "coordinator", "worker", ""):
                for artifact in (*iceberg_dependencies, *connector_dependencies, filesystem_api,
                                 *(item for provider, item in filesystem_dependencies.items()
                                   if role != "coordinator" or provider != "local")):
                    location = f"{name}/lib/{role + '/' if role else ''}{artifact.name}"
                    with packaged.extractfile(location) as content:
                        self.assertEqual(hashlib.sha512(artifact.read_bytes()).digest(),
                                         hashlib.sha512(content.read()).digest())
        # Removing a connector's ordinary ServiceLoader registration breaks
        # the actual staging command, even though all expected JARs exist.
        lance = next(path for path in connector_dependencies if "-lance-" in path.name)
        jar(lance, "fixture.connector.lance", [factory_classes["lance"]])
        result = subprocess.run([sys.executable, str(project / "deploy/docker/stage-role-classpaths.py"),
                                 str(project), str(self.root / "missing-provider")],
                                capture_output=True, text=True, timeout=120)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Missing fixture connector lance", result.stderr)

    def test_source_identity_rejects_dirty_or_wrong_revision_and_excludes_untracked_config(self):
        project = self.root / "project"
        project.mkdir()
        (project / "bin").mkdir()
        source_file = project / "bin/launcher.sh"
        source_file.write_text("fixture")
        subprocess.run(["git", "init", "-q", project], check=True)
        subprocess.run(["git", "-C", project, "add", "."], check=True)
        subprocess.run(["git", "-C", project, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                        "commit", "-qm", "fixture"], check=True)
        commit = subprocess.check_output(["git", "-C", project, "rev-parse", "HEAD"], text=True).strip()
        self.assertGreater(release.source_identity(project, commit), 0)
        (project / "bin/local-secret.txt").write_text("untracked fixture")
        output = self.root / "output"
        release.copy_source_tree(project, "bin", output)
        self.assertEqual(["launcher.sh"], [f.name for f in (output / "bin").iterdir()])
        with self.assertRaisesRegex(ValueError, "differs"):
            release.source_identity(project, SOURCE)
        source_file.write_text("modified")
        with self.assertRaises(subprocess.CalledProcessError):
            release.source_identity(project, commit)


if __name__ == "__main__":
    unittest.main()
