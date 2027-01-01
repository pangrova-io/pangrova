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


# Inspect the host closure only. Isolated connector drivers are selected and
# verified separately by the connector's own installation policy.
RETIRED_STORAGE = re.compile(
    r"org/pangrova/persistence/(?:jdbc/|[^/]+/postgresql/)"
    r"|org/postgresql/|com/zaxxer/hikari/|org/flywaydb/"
    r"|META-INF/pangrova/schema-migrations[.]tsv$"
)
RETIRED_DEPENDENCY = re.compile(
    r"^(?:pangrova-metastore-.*(?:postgresql|jdbc|migrations)|pangrova-persistence-.*"
    r"|postgresql-|pgjdbc-|HikariCP-|flyway-).*[.]jar$")


def host_member(role, source, member):
    path = member.split("/", 3)[-1] if member.startswith("META-INF/versions/") else member
    if RETIRED_STORAGE.match(path):
        raise ValueError(f"Retired internal storage in {role} runtime {source.name}: {member}")
    return path


def reject_retired_dependency(role, name):
    if RETIRED_DEPENDENCY.match(name):
        raise ValueError(f"Retired internal storage dependency in {role} runtime: {name}")


def inspect_executables(project):
    # These shaded jars bypass the role inventories. Docker and archive
    # assembly separately require exactly one executable for each process.
    for module in ("pangrova-client/pangrova-client-cli", "pangrova-shuffle/pangrova-shuffle-service"):
        target = project / module / "target"
        artifact = target.parent.name
        for source in target.glob(f"{artifact}-*-exec.jar"):
            with ZipFile(source) as jar:
                for member in jar.namelist():
                    host_member(artifact, source, member)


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
            path = host_member(role, source, member)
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
import org.pangrova.protocol.catalog.ConnectorServiceContracts;

public class ReleaseConnectorProbe {
    public static void main(String[] args) throws Exception {
        Path roleDirectory = Path.of(args[0]).toRealPath();
        ClassLoader loader = ConnectorPluginInventory.class.getClassLoader();
        for (int i = 1; i < args.length; i++) {
            ConnectorRole role = ConnectorRole.valueOf(args[i]);
            try (var inventory = ConnectorPluginInventory.open(loader, role, Optional.empty(),
                    ConnectorServiceContracts.INSTANCE)) {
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


LANCE_MODULE = Path("pangrova-connector/pangrova-connector-lance")
ISOLATED_LANCE_PROBE = """import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;

public class ReleaseIsolatedLanceProbe {
    private static final String FACTORY = "org.pangrova.connector.lance.LanceConnectorFactory";
    private static final String CATALOG = "release_isolated_lance";

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

    private static ClassLoader requirePluginLoader(ClassLoader host, Path pluginArtifact) {
        ClassLoader plugin = Thread.currentThread().getContextClassLoader();
        require(plugin != host, "Lance did not enter its installed plugin scope");
        try {
            require(plugin.loadClass(ManagedSourceCatalog.class.getName()) == ManagedSourceCatalog.class,
                    "Managed source API identity differs between host and plugin");
            var origin = Path.of(plugin.loadClass(FACTORY).getProtectionDomain()
                    .getCodeSource().getLocation().toURI()).toRealPath();
            require(origin.equals(pluginArtifact), "Lance resolved outside its actual staged artifact");
            require(plugin.loadClass("com.fasterxml.jackson.databind.ObjectMapper").getClassLoader() == plugin,
                    "Lance Jackson dependency did not remain private under NARROW policy");
            return plugin;
        } catch (ReflectiveOperationException | java.net.URISyntaxException | java.io.IOException failure) {
            throw new IllegalStateException("Cannot verify Lance private loader", failure);
        }
    }

    public static void main(String[] args) throws Exception {
        Path pluginRoot = Path.of(args[0]).toRealPath();
        Path pluginArtifact = Path.of(args[1]).toRealPath();
        ClassLoader host = ConnectorPluginInventory.class.getClassLoader();
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try {
            host.loadClass(FACTORY);
            throw new IllegalStateException("Lance is still bundled in the candidate host");
        } catch (ClassNotFoundException expected) {
            // The private installed artifact must supply the factory.
        }
        ConnectorSession session = new ConnectorSession() {
            public String getUser() { return "release-probe"; }
            public Optional<String> getCatalog() { return Optional.of(CATALOG); }
            public Optional<String> getSchema() { return Optional.empty(); }
            public Map<String, String> getProperties() { return Map.of("tenant_id", "release-probe"); }
            public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
        var listed = new java.util.concurrent.atomic.AtomicInteger();
        // This positive, read-only callback represents the host SPI, not a durable catalog
        // proof. Calling actual Lance metadata exercises the plugin's private dependencies.
        ManagedSourceCatalog catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(host,
                new Class<?>[] {ManagedSourceCatalog.class}, (object, method, arguments) -> {
            require(Thread.currentThread().getContextClassLoader() == caller,
                    "Lance host metadata callback did not restore its original context");
            return switch (method.getName()) {
                case "deployment" -> new SourceCatalogDeployment(CATALOG, "release-probe", 1);
                case "listSchemas" -> {
                    listed.incrementAndGet();
                    require(arguments[0].equals("release-probe") && arguments[1].equals("")
                            && ((Integer) arguments[2]) > 0, "Unexpected catalog SPI listing contract");
                    yield List.of("schema_probe");
                }
                default -> throw new UnsupportedOperationException(method.getName());
            };
        });
        for (int i = 2; i < args.length; i++) {
            ConnectorRole role = ConnectorRole.valueOf(args[i]);
            var nativeCallbacks = new java.util.concurrent.atomic.AtomicInteger();
            var catalogCallbacks = new java.util.concurrent.atomic.AtomicInteger();
            var context = new ConnectorContext() {
                public Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane>
                        nativeDatasetControlPlane() {
                    require(Thread.currentThread().getContextClassLoader() == caller,
                            "Lance Native control callback did not restore the original host context");
                    nativeCallbacks.incrementAndGet();
                    return Optional.empty();
                }
                public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                    require(Thread.currentThread().getContextClassLoader() == caller,
                            "Lance catalog lookup did not restore the original host context");
                    catalogCallbacks.incrementAndGet();
                    return role == ConnectorRole.COORDINATOR ? Optional.of(catalog) : Optional.empty();
                }
            };
            ClassLoader plugin;
            try (var inventory = ConnectorPluginInventory.open(host, role, Optional.of(pluginRoot),
                    ConnectorServiceContracts.INSTANCE)) {
                // Verify the actual artifact-owned service in its private scope, independently of host callbacks.
                try (var lease = inventory.acquireService("lance", LanceCompactionCatalogFormat.class).orElseThrow()) {
                    plugin = lease.call(format -> {
                        ClassLoader owner = requirePluginLoader(host, pluginArtifact);
                        require(format.getClass().getClassLoader() == owner,
                                "Lance shared format service did not use the factory artifact owner");
                        return owner;
                    });
                }
                try (var lease = inventory.acquireService("lance",
                        org.pangrova.protocol.catalog.LanceRecordedCompactionPlanningFormat.class).orElseThrow()) {
                    require(lease.call(service -> service.getClass().getClassLoader() == plugin
                                    && Thread.currentThread().getContextClassLoader() == plugin),
                            "Lance recorded planning service has a different artifact owner");
                }
                // Resolving just the service class misses lazy JVM linkage of its parameter types.
                for (Class<?> contractType : List.of(
                        org.pangrova.protocol.catalog.LanceRecordedPlanningCommand.class,
                        org.pangrova.protocol.catalog.LanceCompactionFinalAssignment.class,
                        org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.class,
                        org.pangrova.execution.api.ownership.ExecutionAnchor.class)) {
                    require(plugin.loadClass(contractType.getName()) == contractType,
                            "Lance contract type has a second owner: " + contractType.getName());
                }
                var factory = inventory.registry().require("lance");
                var contract = factory.storageContract();
                require(contract.provider().equals("lance"), "Unexpected Lance storage contract");
                for (String warehouse : List.of("file:///release-probe/warehouse",
                        "s3://release-probe/warehouse", "oss://release-probe/warehouse")) {
                    var properties = Map.of("warehouse", warehouse);
                    require(contract.policyFor(properties) == RoutePolicy.REQUIRE_STANDARD_BINDING,
                            "Missing Lance storage binding for " + warehouse);
                    listed.set(0);
                    nativeCallbacks.set(0);
                    catalogCallbacks.set(0);
                    factory.validateConfiguration(properties);
                    var connector = factory.create(CATALOG, properties, context);
                    try {
                        require(Thread.currentThread().getContextClassLoader() == caller, "Factory context was not restored");
                        require(nativeCallbacks.get() == 1 && catalogCallbacks.get() == 1,
                                "Lance factory did not invoke both original host context ports exactly once");
                        if (role == ConnectorRole.COORDINATOR) {
                            require(connector.getMetadata(session).listSchemaNames(session).equals(List.of("schema_probe")),
                                    "Lance metadata did not traverse the actual SPI");
                        } else {
                            // A Worker has no managed catalog authority; initialize its decoding interfaces only.
                            require(connector.getMetadata(session) != null, "Worker metadata service did not initialize");
                        }
                        require(listed.get() == (role == ConnectorRole.COORDINATOR ? 1 : 0),
                                "Lance metadata host listing callback count changed");
                        var codec = connector.getOutputHandleCodec();
                        require(codec.codecVersion() > 0 && codec.typeUrl().contains("lance"),
                                "Lance output codec did not initialize");
                        require(connector.getSplitManager() != null, "Lance split manager did not initialize");
                    } finally {
                        connector.shutdown();
                    }
                    require(Thread.currentThread().getContextClassLoader() == caller,
                            "Connector invocation did not restore host context");
                    System.out.println("Isolated Lance warehouse verified: " + role + " " + warehouse);
                }
            }
            require(plugin.getResource("META-INF/services/org.pangrova.connector.api.plugin.ConnectorFactory") == null,
                    "Lance plugin loader retained resources after catalog and inventory shutdown");
            System.out.println("Isolated Lance artifact and metadata SPI verified: " + role);
        }
    }
}
"""


PAIMON_MODULE = Path("pangrova-connector/pangrova-connector-paimon")
# The official codegen-loader POM embeds the optional codegen dependency
# under paimon-codegen/; it is not a separate thin-runtime artifact.
PAIMON_RUNTIME_MODULES = ("core", "common", "api", "format", "arrow", "codegen-loader")
PAIMON_CODEGEN_CLASSES = (
    "org/apache/paimon/codegen/CodeGenLoader.class",
    "paimon-codegen/org/apache/paimon/codegen/CodeGeneratorImpl.class",
    "paimon-codegen/org/apache/paimon/codegen/ComparatorCodeGenerator.class",
    "paimon-codegen/org/apache/paimon/codegen/ProjectionCodeGenerator.class",
    "paimon-codegen/org/apache/paimon/codegen/EqualiserCodeGenerator.class",
)
ICEBERG_MODULE = Path("pangrova-connector/pangrova-connector-iceberg")
ISOLATED_CATALOG_PROBE = """import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.batch.api.page.Page;
import org.pangrova.types.value.TypedRow;

public class ReleaseIsolatedCatalogProbe {
    // Explicit official release qualification fixtures, not server/provider routing.
    private enum Format {
        PAIMON("paimon", "PaimonConnectorFactory", "org.apache.paimon.catalog.CatalogFactory"),
        ICEBERG("iceberg", "IcebergConnectorFactory", "org.apache.iceberg.CatalogUtil");

        final String provider;
        final String factory;
        final String sdk;

        Format(String provider, String factory, String sdk) {
            this.provider = provider;
            this.factory = "org.pangrova.connector." + provider + "." + factory;
            this.sdk = sdk;
        }

        Map<String, String> localProperties(Path warehouse) {
            return switch (this) {
                case PAIMON -> Map.of("warehouse", warehouse.toUri().toString(),
                        "metastore", "filesystem", "temp-dir", warehouse.resolve("draft").toString());
                case ICEBERG -> Map.of("warehouse", warehouse.toUri().toString(), "type", "hadoop");
            };
        }
    }

    private static final SchemaTableName TABLE = new SchemaTableName("release_probe", "events");
    private static final ConnectorTableMetadata DEFINITION = new ConnectorTableMetadata(TABLE,
            List.of("id", "value"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
            new ConnectorTableMetadata.Column("value", PangrovaType.VARCHAR)), Map.of());

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

    private static void requirePluginLoader(ClassLoader host, ClassLoader plugin, Path pluginArtifact,
            Format format, String sdkVersion) {
        require(plugin != host, format + " did not enter its installed plugin scope");
        try {
            require(plugin.loadClass(ConnectorFactory.class.getName()) == ConnectorFactory.class,
                    format + " does not share the host API identity");
            Class<?> factory = plugin.loadClass(format.factory);
            Path origin = Path.of(factory.getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath();
            require(factory.getClassLoader() == plugin && origin.equals(pluginArtifact),
                    format + " factory resolved outside its staged artifact");
            Class<?> sdk = plugin.loadClass(format.sdk);
            Path sdkOrigin = Path.of(sdk.getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath();
            require(sdk.getClassLoader() == plugin && sdkOrigin.getParent().equals(pluginArtifact.getParent())
                            && sdkOrigin.getFileName().toString().equals(format.provider + "-core-" + sdkVersion + ".jar"),
                    format + " SDK did not resolve to the independently packaged official module: " + sdkOrigin);
        } catch (ReflectiveOperationException | java.net.URISyntaxException | java.io.IOException failure) {
            throw new IllegalStateException("Cannot verify " + format + " private loader", failure);
        }
    }

    private static void verifyPaimonCodegen(ClassLoader plugin, Candidate candidate) {
        // Exercise the official embedded code generator through its own loader.
        // The host has no Paimon SDK classes and this shared probe admits no write capability.
        try {
            var codegenLoader = plugin.loadClass("org.apache.paimon.codegen.CodeGenLoader");
            Path origin = Path.of(codegenLoader.getProtectionDomain().getCodeSource().getLocation().toURI())
                    .toRealPath();
            require(origin.getParent().equals(candidate.artifact().getParent())
                            && origin.getFileName().toString().equals(
                                "paimon-codegen-loader-" + candidate.sdkVersion() + ".jar"),
                    "Paimon embedded code generation did not use its pinned private SDK loader");
            var generator = codegenLoader.getMethod("getCodeGenerator").invoke(null);
            require(generator.getClass().getName().equals("org.apache.paimon.codegen.CodeGeneratorImpl"),
                    "Paimon SDK embedded code generator did not initialize");
            var dataType = plugin.loadClass("org.apache.paimon.types.DataType");
            var dataTypes = plugin.loadClass("org.apache.paimon.types.DataTypes");
            var rowTypeClass = plugin.loadClass("org.apache.paimon.types.RowType");
            var types = java.lang.reflect.Array.newInstance(dataType, 2);
            var integer = dataTypes.getMethod("INT").invoke(null);
            java.lang.reflect.Array.set(types, 0, integer);
            java.lang.reflect.Array.set(types, 1, integer);
            var rowType = rowTypeClass.getMethod("of", types.getClass()).invoke(null, types);
            var generatorType = plugin.loadClass("org.apache.paimon.codegen.CodeGenerator");
            var generated = generatorType.getMethod("generateProjection", rowTypeClass, int[].class)
                    .invoke(generator, rowType, new int[] {1, 0});
            var projection = plugin.loadClass("org.apache.paimon.codegen.GeneratedClass")
                    .getMethod("newInstance", ClassLoader.class).invoke(generated, plugin);
            var genericRow = plugin.loadClass("org.apache.paimon.data.GenericRow");
            var row = genericRow.getMethod("of", Object[].class).invoke(null, (Object) new Object[] {11, 22});
            var internalRow = plugin.loadClass("org.apache.paimon.data.InternalRow");
            var projected = plugin.loadClass("org.apache.paimon.codegen.Projection")
                    .getMethod("apply", internalRow).invoke(projection, row);
            require(internalRow.getMethod("getInt", int.class).invoke(projected, 0).equals(22)
                            && internalRow.getMethod("getInt", int.class).invoke(projected, 1).equals(11),
                    "Official Paimon generated projection returned different values");
            System.out.println("Private Paimon embedded SDK generated projection verified");
        } catch (ReflectiveOperationException | java.net.URISyntaxException | java.io.IOException failure) {
            throw new IllegalStateException("Unable to execute the pinned private Paimon code generator", failure);
        }
    }

    private static void verifyPrivateIcebergServices(ConnectorPluginInventory inventory, ClassLoader owner) {
        for (Class<?> type : List.of(
                org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat.class,
                org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat.class,
                org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat.class,
                org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat.class)) {
            try (var lease = inventory.acquireService("iceberg", type).orElseThrow()) {
                require(lease.call(service -> service.getClass().getClassLoader() == owner
                                && Thread.currentThread().getContextClassLoader() == owner),
                        "Iceberg metadata and " + type.getName() + " have different artifact owners");
            }
        }
    }

    private static void verifyPrivatePaimonService(ConnectorPluginInventory inventory, ClassLoader owner,
            Candidate candidate) {
        // This exact artifact-scoped internal service's schema-only SDK call
        // grants no publication or task admission authority.
        try (var service = inventory.acquireService("paimon", PaimonCatalogFormat.class).orElseThrow()) {
            service.call(format -> {
                var plugin = Thread.currentThread().getContextClassLoader();
                require(plugin == owner, "Paimon metadata and private format service have different owners");
                try {
                    var input = plugin.loadClass("org.apache.hadoop.mapreduce.lib.input.FileInputFormat");
                    require(input.getClassLoader() == plugin, "Paimon Parquet commits require private MapReduce");
                    for (Class<?> contractType : List.of(PaimonCatalogFormat.class,
                            org.pangrova.protocol.catalog.PaimonServingCatalog.class,
                            org.pangrova.protocol.catalog.PaimonOssLogicalReadSource.class)) {
                        require(plugin.loadClass(contractType.getName()) == contractType,
                                "Paimon contract type has a second owner: " + contractType.getName());
                    }
                } catch (ClassNotFoundException failure) {
                    throw new IllegalStateException("Cannot resolve Paimon format contract or Parquet runtime", failure);
                }
                var initial = format.initialSchema(DEFINITION, "s3://release-probe/warehouse/events");
                require(initial.objectUri().endsWith("/schema/schema-0") && initial.wire().length > 0,
                        "Actual Paimon SDK did not return an initial schema");
                verifyPaimonCodegen(plugin, candidate);
                return null;
            });
        }
    }

    private record Candidate(Format format, Path artifact, String sdkVersion) {
        String catalogName() { return "release_isolated_" + format.provider; }
    }

    private static final class CatalogOwner implements AutoCloseable {
        private final Candidate candidate;
        private final Connector connector;
        private final ConnectorSession session;
        private boolean closed;

        CatalogOwner(Candidate candidate, Connector connector) {
            this.candidate = candidate;
            this.connector = connector;
            session = new ConnectorSession() {
                public String getUser() { return "release-probe"; }
                public Optional<String> getCatalog() { return Optional.of(candidate.catalogName()); }
                public Optional<String> getSchema() { return Optional.empty(); }
                public Map<String, String> getProperties() { return Map.of("tenant_id", "release-probe"); }
                public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
            };
        }

        void seed() {
            var metadata = connector.getMetadata(session);
            metadata.createSchema(session, TABLE.schema(), Map.of());
            var output = metadata.createTable(session, DEFINITION);
            // The ordinary local Iceberg PageSink contract permits this write.
            // Paimon durable publication requires its actual coordinator-owned
            // commit context; metadata qualification must not simulate that authority.
            if (candidate.format() == Format.ICEBERG) {
                var rows = List.of(TypedRow.builder().putRaw("id", 1L).putString("value", "alpha").build(),
                                   TypedRow.builder().putRaw("id", 2L).putString("value", "beta").build());
                // Two independently written original SDK files retain the same two rows,
                // allowing the private role probe to enumerate a real metadata rewrite group.
                var fragments = new ArrayList<byte[]>();
                for (var row : rows) {
                    try (var sink = connector.getPageSinkProvider().createPageSink(
                            ConnectorTransactionHandle.empty(), session, output)) {
                        sink.appendPage(new Page(DEFINITION.columns(), List.of(row)));
                        fragments.add(sink.finishWithMetadata());
                    }
                }
                metadata.finishDistributedWrite(session, output, fragments);
            }
        }

        ClassLoader reopen() {
            var metadata = connector.getMetadata(session);
            require(metadata.listSchemaNames(session).contains(TABLE.schema()),
                    "Actual " + candidate.format() + " filesystem catalog could not reopen the schema");
            var handle = metadata.getTableHandle(session, TABLE);
            require(handle != null, candidate.format() + " did not reopen its published table");
            var declaration = metadata.getTableMetadata(session, handle);
            require(declaration.columns().equals(DEFINITION.columns())
                            && declaration.typedColumns().stream().map(ConnectorTableMetadata.Column::type).toList()
                                .equals(DEFINITION.typedColumns().stream().map(ConnectorTableMetadata.Column::type).toList()),
                    candidate.format() + " did not reopen the actual shared typed declaration");
            if (candidate.format() == Format.ICEBERG) {
                verifyIcebergRows(metadata, handle);
                verifyIcebergCompactionPages(metadata, handle);
            }
            // Format-owned handles identify the genuine serving loader without private reflection.
            return handle.getClass().getClassLoader();
        }

        private void verifyIcebergRows(org.pangrova.connector.api.metadata.ConnectorMetadata metadata,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle) {
            var columnHandles = metadata.getColumnHandles(session, handle);
            var tx = ConnectorTransactionHandle.empty();
            var source = connector.getSplitManager().getSplits(tx, session, handle,
                    DynamicFilter.ALL, Constraint.EMPTY);
            var observed = new java.util.TreeMap<Long, String>();
            try {
                while (!source.isFinished()) {
                    var batch = source.getNextBatch(1);
                    require(batch.size() <= 1, "Iceberg split batch exceeded its bound");
                    for (var split : batch) {
                        var execution = org.pangrova.protocol.source.CanonicalConnectorSplit.from(split);
                        require(split.dataFilePaths().contains(execution.getOpaqueLocation()),
                                "Host execution split must identify the original Iceberg data file");
                        var reader = connector.getPageSourceProvider().createPageSource(tx, session,
                            split, handle, List.of(columnHandles.get("id"), columnHandles.get("value")),
                            DynamicFilter.ALL);
                        try {
                            while (!reader.isFinished()) {
                                var page = reader.getNextPage();
                                if (page != null) {
                                    require(page.columns().equals(DEFINITION.columns()), "Iceberg projection mismatch");
                                    for (var record : page.rows()) {
                                        require(observed.put((Long) record.getRaw("id"),
                                                (String) record.getRaw("value")) == null, "Duplicate row");
                                    }
                                }
                            }
                        } finally {
                            reader.close();
                        }
                    }
                }
            } finally {
                source.close();
            }
            require(observed.equals(Map.of(1L, "alpha", 2L, "beta")), "Data roundtrip mismatch " + observed);
            System.out.println("Private Iceberg data roundtrip rows=" + observed.size());
        }

        private void verifyIcebergCompactionPages(org.pangrova.connector.api.metadata.ConnectorMetadata metadata,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle) {
            // This metadata-only proof does not admit, stage or publish a maintenance run.
            var caller = Thread.currentThread().getContextClassLoader();
            int[] checkpoints = {0};
            Runnable checkpoint = () -> {
                require(Thread.currentThread().getContextClassLoader() == caller,
                        "Iceberg metadata planner did not restore caller context");
                checkpoints[0]++;
            };
            var table = metadata.getTableIdentity(session, handle).orElseThrow();
            var version = metadata.observeVersion(session, handle).orElseThrow();
            var run = new ConnectorMaintenanceRun(java.util.UUID.randomUUID(), java.util.UUID.randomUUID(),
                    "release-probe", 1, version.token());
            var bytes = 1024L * 1024 * 1024;
            var budget = new CompactionPlan.Budget(1, 1024 * 1024, 64, bytes, bytes, 8, bytes);
            var maintenance = CompactionMaintenanceProvider.resolve(metadata, session, handle, run).orElseThrow();
            var plan = maintenance.plan(run, table, budget, checkpoint);
            var exact = new ArrayList<CompactionPlanPage>();
            var position = CompactionPlanPage.Cursor.start(plan);
            while (true) {
                var page = maintenance.nextPage(position, checkpoint);
                exact.add(page);
                if (page.next().isEmpty()) break;
                position = page.next().orElseThrow();
            }
            var visited = new ArrayList<CompactionPlanPage>();
            maintenance.planPages(plan, checkpoint).orElseThrow().visit(page -> {
                require(Thread.currentThread().getContextClassLoader() == caller,
                        "Iceberg deferred page visitor did not restore caller context");
                visited.add(page);
            });
            require(visited.equals(exact), "Iceberg synchronous and repeated planning pages differ");
            var cursored = new ArrayList<CompactionPlanPage>();
            try (var cursor = maintenance.openPlanCursor(plan, checkpoint).orElseThrow()) {
                while (true) {
                    var page = cursor.next(checkpoint);
                    cursored.add(page);
                    if (page.next().isEmpty()) break;
                }
            }
            require(cursored.equals(exact) && checkpoints[0] > 0,
                    "Iceberg deferred cursor differs from the original metadata pages");
            int files = exact.stream().flatMap(page -> page.groups().stream())
                    .mapToInt(CompactionPlan.Group::inputFiles).sum();
            require(files == 2, "Expected two actual original Iceberg input files, observed " + files);
            require(Thread.currentThread().getContextClassLoader() == caller,
                    "Iceberg metadata cursor did not restore caller context");
            System.out.println("Private Iceberg metadata pages=" + exact.size() + " inputFiles=" + files
                    + " checkpoints=" + checkpoints[0] + ", both deferred traversals verified");
        }

        @Override public void close() {
            if (!closed) {
                connector.shutdown();
                closed = true;
            }
        }
    }

    private static void requireIndependentDependencies(List<ClassLoader> owners) throws ClassNotFoundException {
        var privateHadoop = new java.util.HashSet<Class<?>>();
        for (ClassLoader owner : owners) {
            Class<?> dependency = owner.loadClass("org.apache.hadoop.conf.Configuration");
            require(dependency.getClassLoader() == owner && privateHadoop.add(dependency),
                    "Co-resident connectors shared a private Hadoop class or dependency owner");
        }
    }

    public static void main(String[] args) throws Exception {
        Path pluginRoot = Path.of(args[0]).toRealPath();
        Path warehouse = Path.of(args[1]).toRealPath();
        boolean seed = Boolean.parseBoolean(args[2]);
        int count = Integer.parseInt(args[3]);
        ClassLoader host = ConnectorPluginInventory.class.getClassLoader();
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        var candidates = new ArrayList<Candidate>(count);
        int position = 4;
        for (int i = 0; i < count; i++) {
            var format = Format.valueOf(args[position++].toUpperCase(Locale.ROOT));
            var candidate = new Candidate(format, Path.of(args[position++]).toRealPath(), args[position++]);
            try {
                host.loadClass(format.factory);
                throw new IllegalStateException(format + " is still bundled in the candidate host");
            } catch (ClassNotFoundException expected) {
                // Only each actual installed artifact supplies its own factory.
            }
            try {
                host.loadClass(format.sdk);
                throw new IllegalStateException(format + " SDK still has an owner in the candidate host");
            } catch (ClassNotFoundException expected) {
                // The exact official SDK cohort is private to the selected plugin.
            }
            candidates.add(candidate);
        }
        var previousRole = new HashMap<Format, ClassLoader>();
        for (; position < args.length; position++) {
            ConnectorRole role = ConnectorRole.valueOf(args[position]);
            var owners = new ArrayList<ClassLoader>(count);
            try (var inventory = ConnectorPluginInventory.open(host, role, Optional.of(pluginRoot),
                    ConnectorServiceContracts.INSTANCE)) {
                var active = new ArrayList<CatalogOwner>(count);
                Throwable primary = null;
                try {
                    for (Candidate candidate : candidates) {
                        var format = candidate.format();
                        var factory = inventory.registry().require(format.provider);
                        var properties = format.localProperties(warehouse.resolve(format.provider));
                        factory.validateConfiguration(properties);
                        require(factory.storageContract().provider().equals(format.provider), "Unexpected storage contract");
                        var connector = factory.create(candidate.catalogName(), properties, Optional::empty);
                        var catalog = new CatalogOwner(candidate, connector);
                        active.add(catalog);
                        if (seed) {
                            require(role == ConnectorRole.COORDINATOR, "Only the Coordinator qualification seeds metadata");
                            catalog.seed();
                        }
                        ClassLoader owner = catalog.reopen();
                        requirePluginLoader(host, owner, candidate.artifact(), format, candidate.sdkVersion());
                        require(owner != previousRole.put(format, owner) && !owners.contains(owner),
                                "Roles or co-resident formats reused a connector loader");
                        owners.add(owner);
                        if (format == Format.PAIMON) verifyPrivatePaimonService(inventory, owner, candidate);
                        if (format == Format.ICEBERG) verifyPrivateIcebergServices(inventory, owner);
                        require(connector.getOutputHandleCodec().codecVersion() > 0
                                        && connector.getSplitManager() != null,
                                format + " did not initialize its runtime SPI");
                        require(Thread.currentThread().getContextClassLoader() == caller,
                                format + " metadata did not restore host context");
                    }
                    seed = false;
                    if (owners.size() > 1) requireIndependentDependencies(owners);
                    // Both formats remain live while one catalog drains. The
                    // next catalog must still independently reopen its metadata.
                    // The Worker reverses the order to qualify both directions.
                    var closeOrder = new ArrayList<Integer>(active.size());
                    for (int i = 0; i < active.size(); i++) closeOrder.add(i);
                    if (role == ConnectorRole.WORKER) java.util.Collections.reverse(closeOrder);
                    for (int i = 0; i < closeOrder.size(); i++) {
                        active.get(closeOrder.get(i)).close();
                        for (int next = i + 1; next < closeOrder.size(); next++) {
                            int remaining = closeOrder.get(next);
                            require(active.get(remaining).reopen() == owners.get(remaining),
                                    "Closing one catalog changed its neighboring catalog owner");
                        }
                    }
                } catch (Exception | Error failure) {
                    primary = failure;
                    throw failure;
                } finally {
                    var releases = new Runnable[active.size()];
                    for (int i = 0; i < active.size(); i++) releases[i] = active.get(active.size() - 1 - i)::close;
                    ResourceCloser.closeAll(primary, releases);
                }
            }
            for (int i = 0; i < candidates.size(); i++) {
                require(owners.get(i).getResource("META-INF/services/" + ConnectorFactory.class.getName()) == null,
                        candidates.get(i).format() + " role did not physically close its installed loader");
                System.out.println("Isolated " + candidates.get(i).format()
                        + " official SDK and local catalog verified: " + role);
            }
            require(Thread.currentThread().getContextClassLoader() == caller, "Role close did not restore host context");
            if (owners.size() > 1) System.out.println("Co-resident private catalogs and independent close verified: " + role);
        }
    }
}
"""


def connector_runtime_closure(project, module, provider):
    """Use a plugin's resolved Maven runtime rather than its server-mediated classpath."""
    target = project / module / "target"
    properties = dict(line.split("=", 1) for line in
                      (target / "maven-archiver/pom.properties").read_text().splitlines()
                      if line and not line.startswith("#"))
    application = target / f"{properties['artifactId']}-{properties['version']}.jar"
    entries = (target / "runtime-classpath.txt").read_text().strip().split(os.pathsep)
    closure = [application, *(Path(entry) for entry in entries if entry)]
    names = set()
    for artifact in closure:
        if (not artifact.is_file() or artifact.suffix != ".jar" or artifact.name in names
                or artifact.name.startswith(("pangrova-testing-", "pangrova-server-", "pangrova-worker-"))
                or any(character in artifact.name for character in ":\r\n")):
            raise ValueError(f"Invalid {provider} plugin runtime dependency: {artifact}")
        names.add(artifact.name)
    return closure


def require_thin_paimon_sdk(closure, version):
    artifacts = catalog_sdk_artifacts("paimon", closure)
    required = {f"paimon-{module}-{version}.jar" for module in PAIMON_RUNTIME_MODULES}
    sdk_modules = {name for name in artifacts if not name.startswith("paimon-shade-")}
    if (not required <= sdk_modules
            or f"paimon-codegen-{version}.jar" in sdk_modules
            or any(name.startswith("paimon-bundle-") or not name.endswith(f"-{version}.jar")
                   for name in sdk_modules)):
        raise ValueError("Isolated Paimon requires the pinned thin SDK runtime without bundled fallback")
    with ZipFile(artifacts[f"paimon-codegen-loader-{version}.jar"]) as loader:
        for prefix, module in (("", "paimon-codegen-loader"), ("paimon-codegen/", "paimon-codegen")):
            metadata = f"{prefix}META-INF/maven/org.apache.paimon/{module}/pom.properties"
            try:
                fields = dict(line.split("=", 1) for line in loader.read(metadata).decode("utf-8").splitlines()
                              if line and not line.startswith("#"))
            except (KeyError, ValueError) as failure:
                raise ValueError(f"Missing official Paimon codegen metadata for {module}") from failure
            if fields.get("groupId") != "org.apache.paimon" or fields.get("artifactId") != module \
                    or fields.get("version") != version:
                raise ValueError(f"Paimon embedded codegen identity differs: {module}")
        if any(name not in loader.namelist() or not loader.getinfo(name).file_size for name in PAIMON_CODEGEN_CLASSES):
            raise ValueError("Official Paimon codegen-loader does not contain the embedded SDK classes")


def catalog_sdk_artifacts(provider, closure):
    """Select only the format SDK's actual independently resolved artifact cohort.

    The pinned Iceberg / thin Paimon checks validate those artifact names before
    selection. Other dependencies, including the OSS SDK shared by the filesystem,
    Arrow, Hadoop and AWS libraries, are not owned exclusively by a table format.
    """
    return {artifact.name: artifact for artifact in closure if artifact.name.startswith(f"{provider}-")}


def connector_role_host(role, role_dir, applications, sdk_owners=()):
    names = (role_dir / "classpath.list").read_text().splitlines()
    excluded = set()
    for application, provider in applications:
        if application.name not in names or not filecmp.cmp(application, role_dir / application.name, shallow=False):
            raise ValueError(f"{provider} plugin module differs from the staged {role} artifact")
        excluded.add(application.name)
    # Host copies may only be dropped when that exact resolved SDK artifact is
    # also present in the private closure. An unexpected host version cannot be
    # silently removed or borrowed by a plugin.
    for provider, artifacts in sdk_owners:
        for name in names:
            if name.startswith(f"{provider}-"):
                artifact = artifacts.get(name)
                if artifact is None or not filecmp.cmp(artifact, role_dir / name, shallow=False):
                    raise ValueError(f"{provider} SDK differs from the staged {role} artifact: {name}")
                excluded.add(name)
    return [name for name in names if name not in excluded]


def stage_connector_plugin(root, closure, provider):
    plugin = root / provider
    plugin.mkdir(parents=True)
    for artifact in closure:
        target = plugin / artifact.name
        # Plugin inputs can be rewritten in place by a concurrent Maven build.
        # Only files already inside one frozen inventory may share an inode.
        shutil.copyfile(artifact, target)
        if not filecmp.cmp(artifact, target, shallow=False):
            raise ValueError(f"Plugin input changed during staging: {artifact.name}")
    return plugin / closure[0].name


def probe_isolated_connector(role_dir, names, root, class_name, source_text, arguments):
    host = os.pathsep.join(str(role_dir / name) for name in names)
    env = dict(os.environ)
    for key in ("CLASSPATH", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
        env.pop(key, None)
    java = str(Path(env["JAVA_HOME"]) / "bin/java") if env.get("JAVA_HOME") else "java"
    with tempfile.TemporaryDirectory(prefix="pangrova-isolated-plugin-probe-") as work:
        source = Path(work) / f"{class_name}.java"
        source.write_text(source_text)
        subprocess.run([java, "-cp", host, str(source), str(root), *arguments],
                       env=env, cwd=work, check=True, timeout=120)


def lance_runtime_closure(project):
    return connector_runtime_closure(project, LANCE_MODULE, "Lance")


def probe_isolated_lance(role, role_dir, names, root, plugin_artifact):
    probe_isolated_connector(role_dir, names, root, "ReleaseIsolatedLanceProbe", ISOLATED_LANCE_PROBE,
                             (str(plugin_artifact), *CONNECTOR_ROLES[role]))


def verify_isolated_lance(project, role_dir):
    """Qualify a temporary private candidate using the actual standalone role and module closure."""
    role_dir = role_dir.resolve()
    closure = lance_runtime_closure(project)
    names = connector_role_host("standalone", role_dir, [(closure[0], "Lance")])
    with tempfile.TemporaryDirectory(prefix="pangrova-lance-plugin-candidate-") as work:
        root = Path(work) / "plugins"
        artifact = stage_connector_plugin(root, closure, "lance")
        probe_isolated_lance("standalone", role_dir, names, root, artifact)


def qualify_catalog_roles(project, library, modules, install=False):
    """Qualify private SDK catalogs on actual role inventories, optionally staging their installed layout."""
    properties = ET.parse(project / "pom.xml").getroot().find("{*}properties")
    candidates = []
    for module, provider in modules:
        closure = connector_runtime_closure(project, module, provider.capitalize())
        version = properties.findtext(f"{{*}}{provider}.version") if properties is not None else None
        names = {artifact.name for artifact in closure}
        if not version or f"{provider}-core-{version}.jar" not in names:
            raise ValueError(f"Missing pinned {provider} core in independently resolved plugin runtime")
        if provider == "paimon":
            require_thin_paimon_sdk(closure, version)
        release = IcebergRelease(project) if provider == "iceberg" else None
        if release is not None:
            # The private Iceberg closure must itself satisfy the official release
            # lock, not merely inherit verification of the bundled host closure.
            release.require_runtime("isolated Iceberg", names)
        candidates.append((provider, version, closure, release))
    applications = [(closure[0], provider.capitalize()) for provider, _, closure, _ in candidates]
    sdk_owners = [(provider, catalog_sdk_artifacts(provider, closure)) for provider, _, closure, _ in candidates]
    with tempfile.TemporaryDirectory(prefix="pangrova-catalog-plugin-candidate-") as work:
        warehouse = Path(work) / "warehouse"
        for provider, _, _, _ in candidates:
            (warehouse / provider).mkdir(parents=True)
        for role in ("coordinator", "worker", "standalone"):
            role_dir = (library / role).resolve()
            host = connector_role_host(role, role_dir, applications, sdk_owners)
            root = role_dir / "plugins" if install else Path(work) / role
            arguments = [str(warehouse), str(role == "coordinator").lower(), str(len(candidates))]
            for provider, version, closure, release in candidates:
                artifact = stage_connector_plugin(root, closure, provider)
                if release is not None:
                    for dependency in closure:
                        release.verify(f"isolated Iceberg {role}", artifact.parent / dependency.name)
                arguments.extend([provider, str(artifact), version])
            if install:
                host = install_connector_role_inventory(role_dir, host, applications, sdk_owners)
            probe_isolated_connector(role_dir, host, root, "ReleaseIsolatedCatalogProbe", ISOLATED_CATALOG_PROBE,
                                     (*arguments, *CONNECTOR_ROLES[role]))


def verify_isolated_catalogs(project, library, modules):
    qualify_catalog_roles(project, library, modules)


def install_isolated_iceberg(project, library):
    """Explicit installed qualification layout; the default role manifest remains unchanged."""
    qualify_catalog_roles(project, library, [(ICEBERG_MODULE, "iceberg")], install=True)


def install_isolated_paimon(project, library):
    qualify_catalog_roles(project, library, [(PAIMON_MODULE, "paimon")], install=True)


def install_co_resident_catalogs(project, library):
    qualify_catalog_roles(project, library, [(PAIMON_MODULE, "paimon"), (ICEBERG_MODULE, "iceberg")], install=True)


def verify_isolated_paimon(project, library):
    verify_isolated_catalogs(project, library, [(PAIMON_MODULE, "paimon")])


def verify_isolated_iceberg(project, library):
    verify_isolated_catalogs(project, library, [(ICEBERG_MODULE, "iceberg")])


def verify_co_resident_catalogs(project, library):
    verify_isolated_catalogs(project, library, [(PAIMON_MODULE, "paimon"), (ICEBERG_MODULE, "iceberg")])


def verify_installed_connector_runtime(role, provider, plugin, closure):
    """The extracted role must contain exactly the independently resolved private runtime."""
    expected = {artifact.name: artifact for artifact in closure}
    if not plugin.is_dir():
        raise ValueError(f"Missing installed {provider} plugin runtime in {role}")
    installed = {artifact.name: artifact for artifact in plugin.iterdir() if artifact.suffix == ".jar"}
    missing, extra = sorted(expected.keys() - installed.keys()), sorted(installed.keys() - expected.keys())
    if missing or extra:
        raise ValueError(f"Installed {provider} runtime inventory differs in {role}: missing={missing}, extra={extra}")
    for name, artifact in expected.items():
        staged = installed[name]
        if not staged.is_file() or not filecmp.cmp(artifact, staged, shallow=False):
            raise ValueError(f"Installed {provider} runtime artifact differs in {role}: {name}")


def verify_installed_isolated_roles(project, library, selected):
    """Replay the same positive SDK probes from an already installed or extracted role layout."""
    modules = {"iceberg": ICEBERG_MODULE, "paimon": PAIMON_MODULE, "lance": LANCE_MODULE}
    catalog_names = tuple(name for name in selected if name != "lance")
    properties = ET.parse(project / "pom.xml").getroot().find("{*}properties") if catalog_names else None
    runtimes = {}
    sdk_owners = {}
    for name in selected:
        closure = connector_runtime_closure(project, modules[name], name.capitalize())
        version = properties.findtext(f"{{*}}{name}.version") if name in catalog_names else None
        runtimes[name] = (closure, version)
        if name in catalog_names:
            if name == "paimon":
                require_thin_paimon_sdk(closure, version)
            sdk_owners[name] = catalog_sdk_artifacts(name, closure)
    with tempfile.TemporaryDirectory(prefix="pangrova-installed-role-replay-") as work:
        warehouse = Path(work) / "warehouse"
        for name in catalog_names:
            (warehouse / name).mkdir(parents=True)
        for role in CONNECTOR_ROLES:
            role_dir = (library / role).resolve()
            names = (role_dir / "classpath.list").read_text().splitlines()
            root = role_dir / "plugins"
            artifacts = {}
            for name, (closure, _) in runtimes.items():
                application = closure[0]
                plugin = root / name
                installed = plugin / application.name
                verify_installed_connector_runtime(role, name, plugin, closure)
                if application.name in names or not filecmp.cmp(application, installed, shallow=False):
                    raise ValueError(f"Installed {name} provider differs from the selected {role} layout")
                artifacts[name] = installed
                if name in sdk_owners:
                    if any(entry.startswith(f"{name}-") for entry in names) or any(
                            child.name.startswith(f"{name}-") for child in role_dir.glob("*.jar")):
                        raise ValueError(f"Installed {name} SDK still has a host owner in {role}")
                    for sdk_name, artifact in sdk_owners[name].items():
                        if not filecmp.cmp(artifact, root / name / sdk_name, shallow=False):
                            raise ValueError(f"Installed {name} SDK differs from the selected {role} layout: {sdk_name}")
            verify_filesystem_roles(role, role_dir, names)
            if catalog_names:
                arguments = [str(warehouse), str(role == "coordinator").lower(), str(len(catalog_names))]
                for name in catalog_names:
                    arguments.extend([name, str(artifacts[name]), runtimes[name][1]])
                probe_isolated_connector(role_dir, names, root, "ReleaseIsolatedCatalogProbe",
                                         ISOLATED_CATALOG_PROBE, (*arguments, *CONNECTOR_ROLES[role]))
            if "lance" in artifacts:
                probe_isolated_lance(role, role_dir, names, root, artifacts["lance"])


def install_connector_role_inventory(role_dir, names, applications, sdk_owners=()):
    """Stage the exact launcher manifest while keeping the flat regression inventory untouched."""
    manifest = role_dir / "classpath.list"
    original = manifest.read_text().splitlines()
    excluded = [name for name in original if name not in names]
    allowed = {artifact.name for artifact, _ in applications}
    allowed.update(name for _, artifacts in sdk_owners for name in artifacts)
    if not set(excluded) <= allowed:
        raise ValueError("Isolated role installation would remove a shared or unrelated artifact")
    replacement = role_dir / "classpath.list.next"
    replacement.write_text("\n".join(names) + "\n")
    replacement.replace(manifest)
    for name in excluded:
        (role_dir / name).unlink()
    return manifest.read_text().splitlines()


def install_isolated_lance_role(role, role_dir, closure):
    """Stage an installed role candidate, not a temporary second inventory.

    Launchers consume this role's ordered classpath.list. The deployment's existing
    connector.plugin-directory option must select this role's plugins directory.
    The flat regression artifacts are untouched.
    """
    role_dir = role_dir.resolve()
    application = closure[0]
    names = connector_role_host(role, role_dir, [(application, "Lance")])
    root = role_dir / "plugins"
    artifact = stage_connector_plugin(root, closure, "lance")
    # Remove the bundled provider from both the host inventory and role directory.
    # The independently resolved plugin closure now owns the provider artifact.
    # Verify the installed location and exact launcher inventory, not a synthesized
    # classpath with exclusions. Failure aborts staging; no bundled fallback.
    installed = install_connector_role_inventory(role_dir, names, [(application, "Lance")])
    probe_isolated_lance(role, role_dir, installed, root, artifact)
    return root


def install_selected_connector_roles(project, library, selected):
    """Install the chosen role owners and prove the final co-resident inventory."""
    catalog_modules = {"iceberg": ICEBERG_MODULE, "paimon": PAIMON_MODULE}
    catalogs = [(catalog_modules[name], name) for name in selected if name in catalog_modules]
    if catalogs:
        qualify_catalog_roles(project, library, catalogs, install=True)
    if "lance" in selected:
        closure = lance_runtime_closure(project)
        for role in ROLES:
            install_isolated_lance_role(role, library / role, closure)
        if catalogs:
            # Catalog qualification preceded the Lance installation. Replay
            # all selected owners in the final role inventory, not only the
            # last installed connector's probe.
            verify_installed_isolated_roles(project, library, selected)
            return
    # A single installation pass already probed its connectors. Verify the
    # remaining host providers using the launcher's rewritten inventory.
    for role in ROLES:
        role_dir = (library / role).resolve()
        verify_filesystem_roles(role, role_dir, (role_dir / "classpath.list").read_text().splitlines())


def stage(project, library, qualify_lance=False, install_lance=False, qualify_paimon=False,
          qualify_iceberg=False, qualify_catalogs=False, install_iceberg=False, install_paimon=False):
    iceberg = IcebergRelease(project)
    inspect_executables(project)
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
            reject_retired_dependency(role, name)
            if ((role == "worker" and name.startswith(("pangrova-planner-", "pangrova-server-coordinator-",
                                                      "pangrova-coordination-control-")))
                    or (role == "coordinator" and name.startswith(("pangrova-worker-", "pangrova-server-worker-", "pangrova-bundle-")))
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
    if qualify_lance:
        verify_isolated_lance(project, library / "standalone")
    if qualify_catalogs:
        verify_co_resident_catalogs(project, library)
    else:
        if qualify_paimon:
            verify_isolated_paimon(project, library)
        if qualify_iceberg:
            verify_isolated_iceberg(project, library)
    selected = tuple(name for name, enabled in (("iceberg", install_iceberg), ("paimon", install_paimon),
                                                  ("lance", install_lance)) if enabled)
    if selected:
        install_selected_connector_roles(project, library, selected)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=Path)
    parser.add_argument("library", type=Path)
    lance = parser.add_mutually_exclusive_group()
    lance.add_argument("--qualify-isolated-lance", action="store_true",
                       help="Verify the actual private Lance candidate without changing the release layout")
    lance.add_argument("--install-isolated-lance", action="store_true",
                       help="Stage an isolated Lance qualification layout in each role; "
                            "configure connector.plugin-directory to that role's plugins directory")
    paimon = parser.add_mutually_exclusive_group()
    paimon.add_argument("--qualify-isolated-paimon", action="store_true",
                        help="Verify independently packaged Paimon with the actual Coordinator/Worker/standalone "
                             "role inventories; leave the default release layout unchanged")
    paimon.add_argument("--install-isolated-paimon", action="store_true",
                        help="Stage an isolated official Paimon qualification layout in each role; "
                             "combine with --install-isolated-iceberg for co-resident installed qualification")
    iceberg = parser.add_mutually_exclusive_group()
    iceberg.add_argument("--qualify-isolated-iceberg", action="store_true",
                         help="Verify independently packaged official Iceberg against the publisher lock and actual "
                              "role inventories; leave the default release layout unchanged")
    iceberg.add_argument("--install-isolated-iceberg", action="store_true",
                         help="Stage an isolated official Iceberg qualification layout in each role; "
                              "configure connector.plugin-directory to that role's plugins directory")
    parser.add_argument("--qualify-isolated-catalogs", action="store_true",
                        help="Qualify both Iceberg and Paimon simultaneously in the actual role inventory")
    parser.add_argument("--verify-installed-isolated-connector", action="append", default=[],
                        choices=("iceberg", "lance", "paimon"),
                        help="Replay an existing installed role qualification after relocation; "
                             "repeat for each selected private connector")
    args = parser.parse_args()
    if args.verify_installed_isolated_connector:
        if any((args.qualify_isolated_lance, args.install_isolated_lance, args.qualify_isolated_paimon,
                args.qualify_isolated_iceberg, args.qualify_isolated_catalogs,
                args.install_isolated_iceberg, args.install_isolated_paimon)):
            parser.error("Installed role replay is separate from staging")
        verify_installed_isolated_roles(args.project, args.library, args.verify_installed_isolated_connector)
    else:
        stage(args.project, args.library, args.qualify_isolated_lance, args.install_isolated_lance,
              args.qualify_isolated_paimon, args.qualify_isolated_iceberg, args.qualify_isolated_catalogs,
              args.install_isolated_iceberg, args.install_isolated_paimon)
