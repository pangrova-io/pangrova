#!/usr/bin/env python3
"""Build and verify host archives from the exact Native artifacts qualified by CI."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import xml.etree.ElementTree as ET
from zipfile import ZipFile


PLATFORMS = {
    "linux-x86_64": ("linux", "x86_64", "so", 62),
    "linux-aarch_64": ("linux", "aarch64", "so", 183),
    "osx-x86_64": ("osx", "x86_64", "dylib", 0x01000007),
    "osx-aarch_64": ("osx", "aarch64", "dylib", 0x0100000C),
}
ROLE_MAINS = {
    "coordinator": "org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain",
    "worker": "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain",
    "standalone": "org.pangrova.standalone.PangrovaStandaloneMain",
}
ISOLATABLE_CONNECTORS = ("iceberg", "lance", "paimon")
CLI_MAIN = "org.pangrova.client.cli.PangrovaCli"
SHUFFLE_MAIN = "org.pangrova.shuffle.deployment.PangrovaShuffleServer"
NATIVE_LOADER = "org.pangrova.worker.jni.NativeLibraryLoader"
PROBE = '''import java.lang.reflect.Modifier;
public class ReleaseProbe {
    public static void main(String[] args) throws Exception {
        var loader = Thread.currentThread().getContextClassLoader();
        Class<?> main = Class.forName(args[0], false, loader);
        for (String entry : new String[] { "org/postgresql/Driver.class", "org/flywaydb/core/Flyway.class",
                "com/zaxxer/hikari/HikariDataSource.class", "META-INF/pangrova/schema-migrations.tsv" }) {
            if (loader.getResource(entry) != null) {
                throw new IllegalStateException("Retired internal storage in " + args[0] + ": " + entry);
            }
        }
        if (!Modifier.isStatic(main.getMethod("main", String[].class).getModifiers())) {
            throw new IllegalStateException("Missing static main for " + args[0]);
        }
        if (args.length == 2) {
            Class<?> nativeLoader = Class.forName(args[1]);
            nativeLoader.getMethod("load").invoke(null);
        }
        System.out.println("Packaged entry point verified: " + args[0]);
    }
}
'''


ROLE_CONFIGURATION_PROBE = '''import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.YamlConfigLoader;
import org.pangrova.config.constants.ConnectorOptions;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
public class ReleaseRoleConfigurationProbe {
    public static void main(String[] args) throws Exception {
        String role = args[0];
        Path home = Path.of(System.getenv("PANGROVA_HOME")).toRealPath();
        Path expected = home.resolve("lib").resolve(role).resolve("plugins");
        var config = PangrovaConfiguration.fromYamlWithEnvOverride(
                YamlConfigLoader.load(Path.of(args[1])));
        var selected = ConnectorOptions.pluginDirectory(config);
        if (!selected.equals(Optional.of(expected))) {
            throw new IllegalStateException("Packaged role configuration did not select " + expected);
        }
        var loader = Thread.currentThread().getContextClassLoader();
        var processRoles = role.equals("standalone") ? List.of(ConnectorRole.COORDINATOR, ConnectorRole.WORKER)
                : List.of(ConnectorRole.valueOf(role.toUpperCase(Locale.ROOT)));
        for (var processRole : processRoles) {
            try (var inventory = ConnectorPluginInventory.open(loader, processRole, selected,
                    ConnectorServiceContracts.INSTANCE)) {
                for (int index = 2; index < args.length; index++) {
                    String connector = args[index];
                    var factory = inventory.registry().require(connector);
                    if (!factory.getName().equals(connector)
                            || !factory.storageContract().provider().equals(connector)) {
                        throw new IllegalStateException("Role configuration selected the wrong connector: " + connector);
                    }
                    System.out.println("Packaged private role configuration verified: "
                            + role + " " + processRole + " " + connector);
                }
            }
            if (Thread.currentThread().getContextClassLoader() != loader) {
                throw new IllegalStateException("Connector inventory did not restore the caller context");
            }
            System.out.println("Packaged private role configuration closed: " + role + " " + processRole);
        }
    }
}
'''


def fail(message):
    raise ValueError(message)


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def source_identity(project, expected):
    if not re.fullmatch(r"[0-9a-f]{40}", expected):
        fail("Expected a full source commit")
    actual = subprocess.check_output(
        ["git", "-C", str(project), "rev-parse", "HEAD"], text=True).strip()
    if actual != expected:
        fail(f"Source checkout {actual} differs from release revision {expected}")
    # Maven outputs are untracked/ignored. Tracked changes would invalidate
    # the assertion that Java and Native were built from one source revision.
    subprocess.run(["git", "-C", str(project), "diff", "--quiet", "HEAD", "--"], check=True)
    return int(subprocess.check_output(
        ["git", "-C", str(project), "show", "-s", "--format=%ct", "HEAD"], text=True))


def version(project):
    ns = {"m": "http://maven.apache.org/POM/4.0.0"}
    value = ET.parse(project / "pom.xml").getroot().findtext("m:version", namespaces=ns)
    if not value or not re.fullmatch(r"[0-9][A-Za-z0-9._-]*", value):
        fail("Invalid Maven project version")
    return value


def tag_version(tag):
    if not re.fullmatch(r"v[0-9][A-Za-z0-9._-]*", tag):
        fail("Release tag must be a single v-prefixed version")
    return tag[1:]


def validate_release_version(tag, maven_version, candidate=False):
    release_version = tag_version(tag)
    if not candidate and (release_version != maven_version or maven_version.upper().endswith("-SNAPSHOT")):
        fail("Publishing requires a tag exactly matching the non-SNAPSHOT Maven project version")
    return release_version


def check_file(path):
    if not path.is_file() or path.is_symlink():
        fail(f"Missing or non-regular release file: {path}")
    return path


def exact_file(directory, name):
    expected = directory / name
    if not directory.is_dir() or sorted(directory.iterdir()) != [expected]:
        fail(f"Expected exactly {name} in {directory}")
    return check_file(expected)


def native_name(classifier, qualified=False):
    ext = PLATFORMS[classifier][2]
    suffix = f"-{classifier}" if qualified else ""
    return f"libpangrova_native{suffix}.{ext}"


def check_native(raw, bundle, classifier):
    check_file(raw)
    check_file(bundle)
    system, arch, ext, machine = PLATFORMS[classifier]
    with raw.open("rb") as source:
        head = source.read(64)
    if system == "linux":
        if len(head) < 64 or head[:6] != b"\x7fELF\x02\x01":
            fail(f"{classifier} requires a 64-bit little-endian ELF shared object")
        file_type, actual_machine = struct.unpack_from("<HH", head, 16)
        if file_type != 3 or actual_machine != machine:
            fail(f"ELF type or architecture mismatch for {classifier}")
    else:
        if len(head) < 32 or head[:4] != b"\xcf\xfa\xed\xfe":
            fail(f"{classifier} requires a thin 64-bit Mach-O dynamic library")
        actual_machine, _, file_type = struct.unpack_from("<III", head, 4)
        if file_type != 6 or actual_machine != machine:
            fail(f"Mach-O type or architecture mismatch for {classifier}")
    raw_sha = sha256(raw)
    expected = f"META-INF/native/{system}/{arch}/libpangrova_native.{ext}"
    with ZipFile(bundle) as jar:
        native_members = [entry for entry in jar.infolist()
                          if Path(entry.filename).name.startswith("libpangrova_native.")]
        if [entry.filename for entry in native_members] != [expected]:
            fail(f"Classifier must contain exactly one canonical Native resource: {expected}")
        with jar.open(native_members[0]) as stream:
            bundled_sha = hashlib.file_digest(stream, "sha256").hexdigest()
        if bundled_sha != raw_sha:
            fail("Raw Native bytes differ from the tested classifier JAR")
    return raw_sha, sha256(bundle)


def read_role_classpath(distribution, role):
    role_dir = distribution / "lib" / role
    names = (role_dir / "classpath.list").read_text().splitlines()
    if not names or len(set(names)) != len(names):
        fail(f"Invalid or duplicate entries in {role} classpath")
    if any(not re.fullmatch(r"[^/:\r\n]+\.jar", name) for name in names):
        fail(f"Non-JAR or non-local path in {role} classpath")
    if set(names) != {jar.name for jar in role_dir.glob("*.jar")}:
        fail(f"{role} classpath does not match the packaged role closure")
    return [check_file(role_dir / name) for name in names]


def attached_jar(project, module, artifact, maven_version):
    target = project / module / "target"
    expected = target / f"{artifact}-{maven_version}-exec.jar"
    if sorted(target.glob(f"{artifact}-*-exec.jar")) != [expected]:
        fail(f"Expected exactly one {artifact} executable from the assembled Maven version")
    return check_file(expected)


def copy_source_tree(project, name, destination):
    tracked = subprocess.check_output(["git", "-C", str(project), "ls-files", "-z", "--", name])
    files = [Path(os.fsdecode(entry)) for entry in tracked.split(b"\0") if entry]
    if not files:
        fail(f"No tracked release source files under {name}")
    for relative in files:
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(check_file(project / relative), target)


def validate_distribution(distribution, bundle_name, bundle_sha):
    for role in ROLE_MAINS:
        entries = read_role_classpath(distribution, role)
        bundles = [entry for entry in entries if entry.name.startswith("pangrova-bundle-")]
        if role == "coordinator":
            if bundles:
                fail("Coordinator must not include the Worker JNI classifier")
        elif len(bundles) != 1 or bundles[0].name != bundle_name or sha256(bundles[0]) != bundle_sha:
            fail(f"{role} is missing the exact tested Native classifier")
    flat_bundle = check_file(distribution / "lib" / bundle_name)
    if sha256(flat_bundle) != bundle_sha:
        fail("Flat role closure contains a different Native classifier")
    for name in ("bin/pangrova.sh", "bin/pangrova-coordinator.sh", "bin/pangrova-worker.sh",
                 "bin/pangrova-standalone.sh", "bin/pangrova-shuffle.sh", "bin/pangrova-cli.sh",
                 "bin/pangrova-classpath.sh", "bin/pangrova-java-options.sh", "etc/coordinator.yml", "etc/worker.yml",
                 "etc/standalone.yml", "etc/shuffle.yml.example", "LICENSE", "NOTICE"):
        check_file(distribution / name)


def files_manifest(distribution):
    lines = []
    for path in sorted(distribution.rglob("*")):
        relative = path.relative_to(distribution).as_posix()
        if path.is_symlink() or "\n" in relative or "\r" in relative:
            fail(f"Invalid file in distribution: {relative}")
        if path.is_dir():
            continue
        check_file(path)
        if relative != "SHA256SUMS":
            lines.append(f"{sha256(path)}  {relative}\n")
    return "".join(lines)


def verify_isolated_role_configuration(distribution, connectors, java, work, env):
    # Resolve the actual packaged YAML and ordered launcher classpath together
    # before reopening the original SDK probes. These fixture-only settings
    # satisfy the trusted default templates; no server or external connection starts.
    distribution = distribution.resolve()
    role_env = {**env, "PANGROVA_HOME": str(distribution),
                "PANGROVA_CONF_DIR": str(distribution / "etc"),
                "PANGROVA_INTERNAL_AUTH_SECRET": "release-role-config-fixture-only",
                "PANGROVA_ADVERTISED_HOST": "localhost", "PANGROVA_COORDINATOR_URL": "http://localhost:8080"}
    probe = Path(work) / "ReleaseRoleConfigurationProbe.java"
    probe.write_text(ROLE_CONFIGURATION_PROBE)
    helper = check_file(distribution / "bin/pangrova-classpath.sh")
    for role in ROLE_MAINS:
        classpath = subprocess.check_output(
            ["bash", "-c", 'source "$1"; pangrova_runtime_classpath "$2"', "release-role-config", str(helper), role],
            cwd=work, env=role_env, text=True, timeout=120).rstrip("\n")
        expected = os.pathsep.join(map(str, read_role_classpath(distribution, role)))
        if classpath != expected:
            fail(f"Packaged launcher classpath differs from the verified {role} inventory")
        config = check_file(distribution / "etc" / f"{role}.yml")
        subprocess.run([java, "-cp", classpath, str(probe), role, str(config), *connectors],
                       check=True, cwd=work, env=role_env, timeout=120)


def verify_runtime(distribution, isolated_connectors=()):
    """Verify actual packaged classes and Native loading, not a database startup."""
    env = dict(os.environ)
    for key in ("CLASSPATH", "PANGROVA_HOME", "PANGROVA_CONF_DIR", "PANGROVA_LOG_DIR",
                "PANGROVA_JAVA_OPTS", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS",
                "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"):
        env.pop(key, None)
    java = str(Path(env["JAVA_HOME"]) / "bin/java") if env.get("JAVA_HOME") else "java"
    with tempfile.TemporaryDirectory(prefix="pangrova-release-probe-") as work:
        probe = Path(work) / "ReleaseProbe.java"
        probe.write_text(PROBE)
        for role, main in ROLE_MAINS.items():
            classpath = os.pathsep.join(map(str, read_role_classpath(distribution, role)))
            arguments = [java, "-cp", classpath, str(probe), main]
            if role in ("worker", "standalone"):
                arguments.append(NATIVE_LOADER)
            subprocess.run(arguments, check=True, cwd=work, env=env, timeout=120)
        for directory, pattern, main in (
                ("cli", "pangrova-client-cli-*-exec.jar", CLI_MAIN),
                ("lib/shuffle", "pangrova-shuffle-service-*-exec.jar", SHUFFLE_MAIN)):
            jars = list((distribution / directory).glob(pattern))
            if len(jars) != 1:
                fail(f"Expected one executable in {directory}")
            subprocess.run([java, "-cp", str(jars[0]), str(probe), main],
                           check=True, cwd=work, env=env, timeout=120)
        for role in (*ROLE_MAINS, "cli", "shuffle"):
            subprocess.run(["bash", str(distribution / "bin" / f"pangrova-{role}.sh"), "--help"],
                           check=True, cwd=work, env=env, timeout=120,
                           stdout=subprocess.DEVNULL)
        if isolated_connectors:
            verify_isolated_role_configuration(distribution, isolated_connectors, java, work, env)


def create_archive(distribution, archive, epoch):
    def normalize(info):
        info.uid = info.gid = 0
        info.uname = info.gname = ""
        info.mtime = epoch
        info.mode = 0o755 if info.isdir() or info.mode & 0o111 else 0o644
        return info
    with archive.open("xb") as output, gzip.GzipFile(filename="", mode="wb", fileobj=output,
                                                    mtime=epoch) as compressed:
        with tarfile.open(fileobj=compressed, mode="w|") as tar:
            tar.add(distribution, arcname=distribution.name, filter=normalize)


def verify_archive(archive, root_name, metadata, run_probes=True, project=None):
    with tempfile.TemporaryDirectory(prefix="pangrova-release-extract-") as work:
        directory = Path(work)
        with tarfile.open(archive, mode="r:gz") as tar:
            members = tar.getmembers()
            names = [member.name for member in members]
            if len(set(names)) != len(names) or any(
                    name != root_name and not name.startswith(root_name + "/")
                    for name in names):
                fail("Release archive has ambiguous entries or an unexpected root")
            tar.extractall(directory, filter="data")
        distribution = directory / root_name
        actual = json.loads(check_file(distribution / "release-provenance.json").read_text())
        if actual != metadata:
            fail("Release archive provenance differs from stage")
        manifest = check_file(distribution / "SHA256SUMS").read_text()
        if files_manifest(distribution) != manifest:
            fail("Release archive content differs from the staged digest manifest")
        validate_distribution(distribution, metadata["bundle"]["name"], metadata["bundle"]["sha256"])
        if run_probes:
            selected = metadata.get("isolatedConnectors", [])
            if selected:
                require_isolated_connector_roles(distribution)
                if project is None:
                    fail("Installed connector replay requires its same-source project")
            verify_runtime(distribution, selected)
            if selected:
                subprocess.run(role_replay_command(project, distribution / "lib", selected), check=True)


def empty_output(directory):
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        fail(f"Release output directory must be empty: {directory}")


def isolated_connector_selection(candidate, connectors):
    selected = tuple(sorted(connectors))
    if len(set(selected)) != len(selected) or any(name not in ISOLATABLE_CONNECTORS for name in selected):
        fail("Choose each supported isolated connector once")
    if selected and not candidate:
        fail("Explicit isolated connector layout requires candidate packaging")
    return selected


def release_connector_layout(candidate, connectors):
    # Manual qualification may select a subset. Published archives and images always carry every provider.
    selected = isolated_connector_selection(candidate, connectors)
    return selected if candidate else ISOLATABLE_CONNECTORS


def role_stage_command(project, library, isolated_connectors):
    return [sys.executable, str(project / "deploy/docker/stage-role-classpaths.py"),
            str(project), str(library),
            *(f"--install-isolated-{name}" for name in isolated_connectors)]


def role_replay_command(project, library, isolated_connectors):
    command = [sys.executable, str(project / "deploy/docker/stage-role-classpaths.py"), str(project), str(library)]
    for name in isolated_connectors:
        command.extend(["--verify-installed-isolated-connector", name])
    return command


def runtime_verification(isolated_connectors):
    proof = {"archiveExtracted": True, "roleEntryPointsLoaded": True, "workerNativeLoaded": True}
    if isolated_connectors:
        proof["isolatedConnectorRolesVerified"] = list(isolated_connectors)
    return proof


def isolated_connector_template(role):
    # The role launcher exports its existing PANGROVA_HOME. The existing YAML
    # resolver then finds this role's own installed private plugin directory
    # at its extracted location, not a path on the packaging runner.
    return (f'\n# Role-local connector installation\nconnector:\n'
            f'  plugin-directory: "${{PANGROVA_HOME}}/lib/{role}/plugins"\n').encode("utf-8")


def configure_isolated_connector_roles(distribution, connectors, configuration="etc"):
    if not connectors:
        return
    for role in ROLE_MAINS:
        path = check_file(distribution / configuration / f"{role}.yml")
        data = path.read_bytes()
        # These are trusted, copied release templates. Refuse a second root
        # connector configuration rather than overriding a future source setting.
        if re.search(rb'(?m)^["\']?connector(?:\.plugin-directory)?["\']?[ \t]*:', data):
            fail(f"Role already configures connector in {path.name}")
        path.write_bytes(data + (b"" if data.endswith(b"\n") else b"\n") + isolated_connector_template(role))
    require_isolated_connector_roles(distribution, configuration)


def require_isolated_connector_roles(distribution, configuration="etc"):
    for role in ROLE_MAINS:
        path = check_file(distribution / configuration / f"{role}.yml")
        block = isolated_connector_template(role)
        data = path.read_bytes()
        if not data.endswith(block) or data.count(block) != 1:
            fail(f"Missing exact isolated connector configuration in {path.name}")
        if not (distribution / "lib" / role / "plugins").is_dir():
            fail(f"Missing installed isolated connector directory for {role}")


def write_isolated_connector_instructions(distribution, connectors):
    if not connectors:
        return
    lines = [
        "# Role-local connector installation",
        "",
        "Selected private connectors: " + ", ".join(connectors) + ".",
        "",
        "The flat inventory supports regression tests. Each server role uses its own",
        "private provider installation. The copied role YAML templates already select",
        "their installed directories relative to PANGROVA_HOME exported by the launcher.",
        "If you supply your own --config, set connector.plugin-directory to the",
        "absolute extracted path for that role.",
        "",
    ]
    for role in ROLE_MAINS:
        lines.append(f"- {role}: <distribution>/lib/{role}/plugins")
    lines.extend([
        "",
        "Keep the selected provider JARs out of the role classpath.",
    ])
    (distribution / "ISOLATED-CONNECTORS.md").write_text("\n".join(lines) + "\n")


def stage_docker_roles(project, distribution):
    selected = release_connector_layout(False, ())
    subprocess.run(role_stage_command(project, distribution / "lib", selected), check=True)
    configure_isolated_connector_roles(distribution, selected, configuration="config")
    write_isolated_connector_instructions(distribution, selected)


def assemble(project, tag, source, classifier, native_dir, bundle_dir, output, run_id, run_attempt,
             candidate=False, isolated_connectors=()):
    isolated_connectors = release_connector_layout(candidate, isolated_connectors)
    epoch = source_identity(project, source)
    maven_version = version(project)
    release_version = validate_release_version(tag, maven_version, candidate)
    empty_output(output)
    raw = exact_file(native_dir, native_name(classifier))
    bundle = exact_file(bundle_dir, f"pangrova-bundle-{maven_version}-{classifier}.jar")
    raw_sha, bundle_sha = check_native(raw, bundle, classifier)
    root_name = f"pangrova-{release_version}-{classifier}"
    metadata = {
        "sourceCommit": source, "releaseTag": tag, "mavenVersion": maven_version,
        "releaseMode": "candidate" if candidate else "publish",
        "classifier": classifier, "ciRunId": run_id, "ciRunAttempt": run_attempt,
        "nativeOrigin": "same-run-ci-native" if classifier.startswith("osx-")
        else "same-source-linux-production-build",
        "native": {"name": native_name(classifier, qualified=True), "sha256": raw_sha},
        "bundle": {"name": bundle.name, "sha256": bundle_sha},
    }
    if isolated_connectors:
        metadata["isolatedConnectors"] = list(isolated_connectors)
    with tempfile.TemporaryDirectory(prefix="pangrova-release-stage-") as work:
        distribution = Path(work) / root_name
        distribution.mkdir()
        subprocess.run(role_stage_command(project, distribution / "lib", isolated_connectors), check=True)
        for name in ("bin", "etc"):
            copy_source_tree(project, name, distribution)
        for name in ("LICENSE", "NOTICE"):
            shutil.copyfile(check_file(project / name), distribution / name)
        configure_isolated_connector_roles(distribution, isolated_connectors)
        write_isolated_connector_instructions(distribution, isolated_connectors)
        (distribution / "cli").mkdir()
        (distribution / "lib/shuffle").mkdir()
        for module, artifact, location in (
                ("pangrova-client/pangrova-client-cli", "pangrova-client-cli", "cli"),
                ("pangrova-shuffle/pangrova-shuffle-service", "pangrova-shuffle-service", "lib/shuffle")):
            executable = attached_jar(project, module, artifact, maven_version)
            shutil.copyfile(executable, distribution / location / executable.name)
        validate_distribution(distribution, bundle.name, bundle_sha)
        (distribution / "release-provenance.json").write_text(json.dumps(metadata, sort_keys=True, indent=2) + "\n")
        (distribution / "SHA256SUMS").write_text(files_manifest(distribution))
        archive = output / (root_name + ".tar.gz")
        create_archive(distribution, archive, epoch)
        verify_archive(archive, root_name, metadata, project=project)
    shutil.copyfile(raw, output / metadata["native"]["name"])
    shutil.copyfile(bundle, output / bundle.name)
    metadata["archive"] = {"name": archive.name, "sha256": sha256(archive)}
    metadata["verification"] = runtime_verification(isolated_connectors)
    (output / (root_name + ".json")).write_text(json.dumps(metadata, sort_keys=True, indent=2) + "\n")


def collect(artifact_root, output, tag, source, run_id, run_attempt, maven_version,
            candidate=False, isolated_connectors=()):
    isolated_connectors = release_connector_layout(candidate, isolated_connectors)
    release_version = validate_release_version(tag, maven_version, candidate)
    empty_output(output)
    expected_dirs = {f"release-dist-{platform}" for platform in PLATFORMS}
    if {path.name for path in artifact_root.iterdir()} != expected_dirs:
        fail("Expected one release distribution artifact per supported platform")
    names = set()
    for classifier in PLATFORMS:
        directory = artifact_root / f"release-dist-{classifier}"
        root_name = f"pangrova-{release_version}-{classifier}"
        descriptor = check_file(directory / (root_name + ".json"))
        metadata = json.loads(descriptor.read_text())
        expected = {
            "sourceCommit": source, "releaseTag": tag, "mavenVersion": maven_version,
            "releaseMode": "candidate" if candidate else "publish",
            "classifier": classifier, "ciRunId": run_id, "ciRunAttempt": run_attempt,
            "nativeOrigin": "same-run-ci-native" if classifier.startswith("osx-")
            else "same-source-linux-production-build",
        }
        if any(metadata.get(key) != value for key, value in expected.items()):
            fail(f"Release artifact identity mismatch: {classifier}")
        if metadata.get("isolatedConnectors", []) != list(isolated_connectors):
            fail(f"Release artifact isolated connector selection differs: {classifier}")
        if metadata.get("verification") != runtime_verification(isolated_connectors):
            fail(f"Release archive missing packaging verification: {classifier}")
        filenames = {
            "native": native_name(classifier, qualified=True),
            "bundle": f"pangrova-bundle-{maven_version}-{classifier}.jar",
            "archive": root_name + ".tar.gz",
        }
        if {path.name for path in directory.iterdir()} != {descriptor.name, *filenames.values()}:
            fail(f"Unexpected or missing release assets: {classifier}")
        for key, filename in filenames.items():
            entry = metadata.get(key, {})
            path = check_file(directory / filename)
            if entry.get("name") != filename or entry.get("sha256") != sha256(path):
                fail(f"Release asset identity mismatch: {filename}")
        check_native(directory / filenames["native"], directory / filenames["bundle"], classifier)
        with tarfile.open(directory / filenames["archive"], mode="r:gz") as tar:
            inner_file = tar.extractfile(root_name + "/release-provenance.json")
            if inner_file is None:
                fail(f"Missing archive provenance: {classifier}")
            with inner_file:
                inner = json.load(inner_file)
            if inner != {key: value for key, value in metadata.items()
                         if key not in ("archive", "verification")}:
                fail(f"Internal archive provenance mismatch: {classifier}")
        # All verification runs in the platform assembly job. Here recheck
        # archive digest, exact release identity and no ambiguous upload paths.
        for path in [descriptor, *(directory / name for name in filenames.values())]:
            if path.name in names:
                fail(f"Duplicate release asset basename: {path.name}")
            names.add(path.name)
            shutil.copyfile(path, output / path.name)
    manifest = "".join(f"{sha256(output / name)}  {name}\n" for name in sorted(names))
    (output / "SHA256SUMS").write_text(manifest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    preflight = commands.add_parser("version-check")
    preflight.add_argument("--project", type=Path, required=True)
    preflight.add_argument("--tag", required=True)
    preflight.add_argument("--candidate", action="store_true")
    docker = commands.add_parser("stage-docker-roles")
    docker.add_argument("--project", type=Path, required=True)
    docker.add_argument("--distribution", type=Path, required=True)
    assembly = commands.add_parser("assemble")
    assembly.add_argument("--project", type=Path, required=True)
    assembly.add_argument("--classifier", choices=PLATFORMS, required=True)
    assembly.add_argument("--native-dir", type=Path, required=True)
    assembly.add_argument("--bundle-dir", type=Path, required=True)
    aggregate = commands.add_parser("collect")
    aggregate.add_argument("--project", type=Path, required=True)
    aggregate.add_argument("--artifact-root", type=Path, required=True)
    for subparser in (assembly, aggregate):
        subparser.add_argument("--tag", required=True)
        subparser.add_argument("--candidate", action="store_true")
        layout = subparser.add_mutually_exclusive_group()
        layout.add_argument("--isolated-connector", action="append", default=[], choices=ISOLATABLE_CONNECTORS,
                            help="Install a private connector in the explicit qualification candidate; "
                                 "repeat for co-resident connectors, use the same selection on collect")
        layout.add_argument("--all-isolated-connectors", action="store_const", dest="isolated_connector",
                            const=ISOLATABLE_CONNECTORS,
                            help="Qualify all supported connectors together in their private role directories")
        subparser.add_argument("--source", required=True)
        subparser.add_argument("--run-id", type=int, required=True)
        subparser.add_argument("--run-attempt", type=int, required=True)
        subparser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    project = args.project.resolve()
    if args.command == "version-check":
        validate_release_version(args.tag, version(project), args.candidate)
        return
    if args.command == "stage-docker-roles":
        stage_docker_roles(project, args.distribution.resolve())
        return
    if args.run_id <= 0 or args.run_attempt <= 0:
        parser.error("Run ID and attempt must be positive")
    if args.command == "assemble":
        assemble(project, args.tag, args.source, args.classifier, args.native_dir,
                 args.bundle_dir, args.output, args.run_id, args.run_attempt, args.candidate,
                 args.isolated_connector)
    else:
        source_identity(project, args.source)
        collect(args.artifact_root, args.output, args.tag, args.source,
                args.run_id, args.run_attempt, version(project), args.candidate, args.isolated_connector)


if __name__ == "__main__":
    main()
