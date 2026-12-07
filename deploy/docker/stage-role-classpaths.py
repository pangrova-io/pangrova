#!/usr/bin/env python3
"""Stage each packaged Maven role's resolved runtime in launch order."""
import argparse
import filecmp
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from zipfile import ZipFile


ROLES = {
    "standalone": Path("pangrova-standalone"),
    "coordinator": Path("pangrova-server/pangrova-server-coordinator"),
    "worker": Path("pangrova-server/pangrova-server-worker"),
}


MAIN_CLASS = {
    "coordinator": "org/pangrova/server/coordinator/bootstrap/PangrovaCoordinatorMain.class",
    "worker": "org/pangrova/server/worker/bootstrap/PangrovaWorkerMain.class",
    "standalone": "org/pangrova/standalone/PangrovaStandaloneMain.class",
}

EXCLUDED_PACKAGES = {
    "coordinator": ("org/pangrova/worker/", "org/pangrova/server/worker/"),
    "worker": ("org/pangrova/planner/", "org/pangrova/coordinator/", "org/pangrova/server/coordinator/"),
    "standalone": (),
}


# Every shipped role includes the Iceberg connector, including data-file
# position deletes and the official scoped S3/OSS format FileIO suppliers.
# Installation does not imply Native provider execution qualification.
ICEBERG_RUNTIME_MODULES = ("api", "core", "common", "bundled-guava", "aws", "aliyun", "data", "parquet", "orc")


class IcebergRelease:
    """Verify the Iceberg bytes actually staged using the publisher lock."""

    def __init__(self, project):
        properties = ET.parse(project / "pom.xml").getroot().find("{*}properties")
        version = properties.findtext("{*}iceberg.version") if properties is not None else None
        oss = properties.findtext("{*}iceberg-oss-sdk.version") if properties is not None else None
        if not version or not oss:
            raise ValueError("Missing pinned Iceberg/OSS SDK releases in project POM")
        self.oss_sdk = f"aliyun-sdk-oss-{oss}.jar"
        self.digests = {}
        lock = project / ".pangrova/scripts/iceberg-release.sha512"
        for line in lock.read_text().splitlines():
            fields = line.split()
            if len(fields) != 2 or not re.fullmatch(r"[0-9a-f]{128}", fields[0]):
                raise ValueError("Invalid Iceberg release checksum lock entry")
            digest, relative = fields
            path = PurePosixPath(relative)
            parts = path.parts
            if (len(parts) != 6 or parts[:3] != ("org", "apache", "iceberg")
                    or not parts[3].startswith("iceberg-") or parts[4] != version
                    or path.suffix not in (".jar", ".pom")
                    or path.name != f"{parts[3]}-{version}{path.suffix}"):
                raise ValueError("Iceberg checksum lock does not match the pinned release")
            if path.suffix == ".jar":
                if path.name in self.digests:
                    raise ValueError(f"Duplicate Iceberg checksum lock artifact: {path.name}")
                self.digests[path.name] = digest
        self.required = {f"iceberg-{module}-{version}.jar" for module in ICEBERG_RUNTIME_MODULES}
        if self.required - self.digests.keys():
            raise ValueError("Iceberg checksum lock omits required runtime artifacts")

    def require_runtime(self, role, names):
        names = set(names)
        actual = {name for name in names if name.startswith("iceberg-")}
        sdk = {name for name in names if name.startswith("aliyun-sdk-oss-")}
        if sdk != {self.oss_sdk}:
            raise ValueError(f"{role} Iceberg OSS SDK runtime differs from the pinned release: {sorted(sdk)}")
        missing = self.required - actual
        unexpected = actual - self.digests.keys()
        if missing or unexpected:
            raise ValueError(f"{role} Iceberg runtime differs from the official release: "
                             f"missing={sorted(missing)}, unexpected={sorted(unexpected)}")

    def verify(self, role, artifact):
        if not artifact.name.startswith("iceberg-"):
            return
        expected = self.digests.get(artifact.name)
        if expected is None:
            raise ValueError(f"Unexpected {role} Iceberg artifact: {artifact.name}")
        digest = hashlib.sha512()
        with artifact.open("rb") as content:
            for chunk in iter(lambda: content.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != expected:
            raise ValueError(f"{role} Iceberg publisher checksum mismatch: {artifact.name}")


class RoleContents:
    """Owners of Pangrova packages, module names and SPI registrations in one process."""

    def __init__(self):
        self.packages = {}
        self.modules = {}
        self.providers = {}

    @staticmethod
    def claim(owners, key, source):
        previous = owners.setdefault(key, source)
        if previous != source:
            raise ValueError(f"Conflicting runtime owners for {key}: {previous.name} and {source.name}")


def check_contents(role, source, application, contents):
    with ZipFile(source) as jar:
        if source == application and MAIN_CLASS[role] not in jar.namelist():
            raise ValueError(f"Missing {role} process entry point in {source.name}")
        contains_engine_classes = False
        for member in jar.namelist():
            path = member
            if member.startswith("META-INF/versions/"):
                path = member.split("/", 3)[-1]
            if path.endswith(".class") and path.startswith(EXCLUDED_PACKAGES[role]):
                raise ValueError(f"Unexpected {role} runtime class in {source.name}: {member}")
            if path.startswith("org/pangrova/") and path.endswith(".class"):
                contains_engine_classes = True
                contents.claim(contents.packages, path.rsplit("/", 1)[0], source)
            if member.startswith("META-INF/services/org.pangrova.") and not member.endswith("/"):
                service = member.removeprefix("META-INF/services/")
                for line in jar.read(member).decode("utf-8").splitlines():
                    provider = line.partition("#")[0].strip()
                    if provider:
                        key = (service, provider)
                        if key in contents.providers:
                            raise ValueError(f"Duplicate {role} service registration {key} in "
                                             f"{source.name} and {contents.providers[key].name}")
                        contents.providers[key] = source
            if role == "coordinator" and path.rsplit("/", 1)[-1] in (
                    "libpangrova_native.so", "libpangrova_native.dylib", "pangrova_native.dll"):
                raise ValueError(f"Unexpected Coordinator native runtime in {source.name}: {member}")
        if contains_engine_classes or source.name.startswith("pangrova-"):
            manifest = jar.read("META-INF/MANIFEST.MF").replace(b"\r\n", b"\n").replace(b"\n ", b"")
            main_section = manifest.partition(b"\n\n")[0]
            names = [line.partition(b": ")[2].decode("utf-8") for line in main_section.splitlines()
                     if line.lower().startswith(b"automatic-module-name: ")]
            if len(names) != 1 or not names[0].strip():
                raise ValueError(f"Expected one Automatic-Module-Name in {source.name}")
            contents.claim(contents.modules, names[0], source)


# Verify the role-scoped SPI registry against the exact staged classpath rather
# than a build/test classpath. This is a discovery/linkage probe, not connector
# catalog startup or data-plane qualification. The bundled factory layout is
# still the runtime arrangement; separately installed plugins are not needed.
CONNECTOR_ROLES = {
    "coordinator": ("COORDINATOR",),
    "worker": ("WORKER",),
    "standalone": ("COORDINATOR", "WORKER"),
}
CONNECTOR_PROBE = """import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;

public class ReleaseConnectorProbe {
    public static void main(String[] args) throws Exception {
        Path roleDirectory = Path.of(args[0]).toRealPath();
        ClassLoader loader = ConnectorPluginInventory.class.getClassLoader();
        for (int i = 1; i < args.length; i++) {
            ConnectorRole role = ConnectorRole.valueOf(args[i]);
            try (var inventory = ConnectorPluginInventory.open(loader, role, Optional.empty())) {
                // This is the distribution's explicit bundled inventory, not a
                // runtime connector routing decision.
                Map<String, String> bundled = Map.of(
                        "iceberg", "org.pangrova.connector.iceberg.IcebergConnectorFactory",
                        "paimon", "org.pangrova.connector.paimon.PaimonConnectorFactory",
                        "lance", "org.pangrova.connector.lance.LanceConnectorFactory");
                for (var entry : bundled.entrySet()) {
                    String provider = entry.getKey();
                    var factory = inventory.registry().require(provider);
                    if (factory.getClass().getClassLoader() != loader
                            || !entry.getValue().equals(factory.getClass().getName())) {
                        throw new IllegalStateException(provider + " does not use its bundled factory");
                    }
                    Path origin = Path.of(factory.getClass().getProtectionDomain()
                            .getCodeSource().getLocation().toURI()).toRealPath();
                    if (!roleDirectory.equals(origin.getParent())
                            || !origin.getFileName().toString().startsWith("pangrova-connector-" + provider + "-")) {
                        throw new IllegalStateException(provider + " loaded outside the staged role: " + origin);
                    }
                    System.out.println("Packaged connector verified: " + role + " " + provider);
                }
            }
        }
    }
}
"""


def verify_connector_roles(role, role_dir, names):
    env = dict(os.environ)
    for key in ("CLASSPATH", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
        env.pop(key, None)
    java = str(Path(env["JAVA_HOME"]) / "bin/java") if env.get("JAVA_HOME") else "java"
    role_dir = role_dir.resolve()
    classpath = os.pathsep.join(str(role_dir / name) for name in names)
    with tempfile.TemporaryDirectory(prefix="pangrova-connector-probe-") as work:
        source = Path(work) / "ReleaseConnectorProbe.java"
        source.write_text(CONNECTOR_PROBE)
        subprocess.run([java, "-cp", classpath, str(source), str(role_dir), *CONNECTOR_ROLES[role]],
                       env=env, cwd=work, check=True, timeout=120)


# Physical filesystem providers serve the role, not each table-format plugin.
# The shared API is the process authority; this inventory only verifies the
# installed classes and closeable SPI owners, without opening cloud clients.
FILESYSTEM_ROLES = {
    "coordinator": ("s3", "oss"),
    "worker": ("local", "s3", "oss"),
    "standalone": ("local", "s3", "oss"),
}
FILESYSTEM_PROBE = """import java.net.URL;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.runtime.classloader.DefaultConnectorClassLoaderFactory;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;

public class ReleaseFilesystemProbe {
    private static void origin(Class<?> type, Path role, String artifact, ClassLoader loader) throws Exception {
        Path source = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath();
        if (type.getClassLoader() != loader || !role.equals(source.getParent())
                || !source.getFileName().toString().startsWith("pangrova-filesystem-" + artifact + "-")) {
            throw new IllegalStateException(type.getName() + " loaded outside its staged filesystem owner: " + source);
        }
    }

    private static void requireSameProviders(Set<String> actual, Set<String> expected, String contract) {
        if (!actual.equals(expected)) {
            throw new IllegalStateException(contract + " staged providers differ: " + actual + " expected " + expected);
        }
    }

    public static void main(String[] args) throws Exception {
        Path role = Path.of(args[0]).toRealPath();
        Set<String> required = Set.of(java.util.Arrays.copyOfRange(args, 1, args.length));
        ClassLoader loader = ObjectStoreProviders.class.getClassLoader();
        for (Class<?> api : new Class<?>[] {BlobStorageFactory.class, ObjectStoreAccessorProvider.class,
                ObjectStoreProviders.class}) {
            origin(api, role, "api", loader);
        }
        // A connector classloader receives precisely the shared filesystem API,
        // not a private copy of the role's provider or cloud SDK classes.
        var isolation = new DefaultConnectorClassLoaderFactory(SharedPackagePolicy.NARROW, Set.of());
        try (var plugin = isolation.createClassLoader("release-filesystem-probe", new URL[0], loader)) {
            for (Class<?> api : new Class<?>[] {BlobStorageFactory.class, ObjectStoreAccessorProvider.class,
                    ObjectStoreProviders.class}) {
                if (plugin.loadClass(api.getName()) != api) {
                    throw new IllegalStateException("Connector has a different filesystem API identity: " + api);
                }
            }
        }
        var factories = new HashMap<String, BlobStorageFactory>();
        for (var factory : ServiceLoader.load(BlobStorageFactory.class, loader)) {
            var id = factory.providerId();
            if (factory.apiVersion() != BlobStorageFactory.API_VERSION || factories.putIfAbsent(id, factory) != null) {
                throw new IllegalStateException("Invalid or duplicate staged FILE factory: " + id);
            }
            origin(factory.getClass(), role, id, loader);
        }
        requireSameProviders(factories.keySet(), required, "FILE");

        var providers = new HashMap<String, Class<?>>();
        for (var candidate : ServiceLoader.load(ObjectStoreAccessorProvider.class, loader)) {
            try (candidate) {
                var id = candidate.storageType().name().toLowerCase(Locale.ROOT);
                if (providers.putIfAbsent(id, candidate.getClass()) != null) {
                    throw new IllegalStateException("Duplicate staged object provider: " + id);
                }
                origin(candidate.getClass(), role, id, loader);
            }
        }
        requireSameProviders(providers.keySet(), required, "Object");
        for (String id : required.stream().sorted().toList()) {
            // Use the actual serving selection path, not just jar entries.
            var factory = BlobStorageFactory.select(Map.of("file.storage-backend", id), factories.values());
            try (var provider = ObjectStoreProviders.open(StorageType.valueOf(id.toUpperCase(Locale.ROOT)))) {
                if (provider.getClass() != providers.get(id) || factory != factories.get(id)) {
                    throw new IllegalStateException("Filesystem serving selection differs from installed owner: " + id);
                }
            }
            System.out.println("Packaged filesystem verified: " + id);
        }
    }
}
"""


def verify_filesystem_roles(role, role_dir, names):
    env = dict(os.environ)
    for key in ("CLASSPATH", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
        env.pop(key, None)
    java = str(Path(env["JAVA_HOME"]) / "bin/java") if env.get("JAVA_HOME") else "java"
    role_dir = role_dir.resolve()
    classpath = os.pathsep.join(str(role_dir / name) for name in names)
    with tempfile.TemporaryDirectory(prefix="pangrova-filesystem-probe-") as work:
        source = Path(work) / "ReleaseFilesystemProbe.java"
        source.write_text(FILESYSTEM_PROBE)
        subprocess.run([java, "-cp", classpath, str(source), str(role_dir), *FILESYSTEM_ROLES[role]],
                       env=env, cwd=work, check=True, timeout=120)


def stage(project, library):
    iceberg = IcebergRelease(project)
    library.mkdir(parents=True, exist_ok=True)
    for role, module in ROLES.items():
        target = project / module / "target"
        properties = dict(line.split("=", 1) for line in
                          (target / "maven-archiver/pom.properties").read_text().splitlines()
                          if line and not line.startswith("#"))
        application = target / f"{properties['artifactId']}-{properties['version']}.jar"
        entries = (target / "runtime-classpath.txt").read_text().strip().split(os.pathsep)
        dependencies = [application, *(Path(entry) for entry in entries)]
        iceberg.require_runtime(role, [source.name for source in dependencies])
        role_dir = library / role
        role_dir.mkdir()
        names = []
        contents = RoleContents()
        for source in dependencies:
            if not source.is_file() or source.suffix != ".jar":
                raise ValueError(f"{role} runtime dependency is missing or is not a JAR: {source}")
            name = source.name
            if name.startswith(("jersey-server-1.", "jersey-servlet-1.", "jersey-guice-1.",
                                "slf4j-log4j12-", "slf4j-reload4j-")):
                continue
            if name in names or any(ch in name for ch in ":\r\n"):
                raise ValueError(f"Ambiguous {role} runtime JAR name: {name}")
            if ((role == "worker" and name.startswith(("pangrova-planner-", "pangrova-server-coordinator-",
                                                      "pangrova-coordination-control-")))
                    or (role == "coordinator" and name.startswith(("pangrova-worker-", "pangrova-server-worker-", "pangrova-native-bundle-")))
                    or name.startswith("pangrova-testing-")):
                raise ValueError(f"Unexpected {role} runtime dependency: {name}")
            check_contents(role, source, application, contents)
            # The frozen regression inventory uses the flat standalone closure.
            flat = library / name
            if role == "standalone":
                shutil.copyfile(source, flat)
            if flat.is_file() and filecmp.cmp(source, flat, shallow=False):
                os.link(flat, role_dir / name)
            else:
                shutil.copyfile(source, role_dir / name)
            # Check the artifact the process will actually load (and the
            # standalone's frozen flat regression inventory).
            iceberg.verify(role, role_dir / name)
            if role == "standalone" and not os.path.samefile(flat, role_dir / name):
                iceberg.verify("standalone flat", flat)
            names.append(name)
        (role_dir / "classpath.list").write_text("\n".join(names) + "\n")
        verify_connector_roles(role, role_dir, names)
        verify_filesystem_roles(role, role_dir, names)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=Path)
    parser.add_argument("library", type=Path)
    args = parser.parse_args()
    stage(args.project, args.library)
