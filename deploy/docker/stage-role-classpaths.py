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


LANCE_MODULE = Path("pangrova-connector/pangrova-connector-lance")
ISOLATED_LANCE_PROBE = """import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;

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
        var seen = new java.util.concurrent.atomic.AtomicReference<ClassLoader>();
        // This positive, read-only callback represents the host SPI, not a durable catalog
        // proof. Calling actual Lance metadata exercises the plugin's private dependencies.
        ManagedSourceCatalog catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(host,
                new Class<?>[] {ManagedSourceCatalog.class}, (object, method, arguments) -> {
            return switch (method.getName()) {
                case "deployment" -> new SourceCatalogDeployment(CATALOG, "release-probe", 1);
                case "listSchemas" -> {
                    require(requirePluginLoader(host, pluginArtifact) == seen.get(),
                            "Metadata and factory entered different plugin owners");
                    require(arguments[0].equals("release-probe") && arguments[1].equals("")
                            && ((Integer) arguments[2]) > 0, "Unexpected catalog SPI listing contract");
                    yield List.of("schema_probe");
                }
                default -> throw new UnsupportedOperationException(method.getName());
            };
        });
        for (int i = 2; i < args.length; i++) {
            ConnectorRole role = ConnectorRole.valueOf(args[i]);
            var context = new ConnectorContext() {
                public Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane>
                        nativeDatasetControlPlane() {
                    seen.set(requirePluginLoader(host, pluginArtifact));
                    return Optional.empty();
                }
                public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                    return role == ConnectorRole.COORDINATOR ? Optional.of(catalog) : Optional.empty();
                }
            };
            try (var inventory = ConnectorPluginInventory.open(host, role, Optional.of(pluginRoot))) {
                var factory = inventory.registry().require("lance");
                Map<String, String> properties = Map.of("warehouse", "file:///release-probe/warehouse");
                require(factory.storageContract().provider().equals("lance"), "Unexpected Lance storage contract");
                factory.validateConfiguration(properties);
                seen.set(null);
                var connector = factory.create(CATALOG, properties, context);
                require(Thread.currentThread().getContextClassLoader() == caller, "Factory context was not restored");
                try {
                    require(seen.get() != null, "Lance factory never reached the host SPI context");
                    if (role == ConnectorRole.COORDINATOR) {
                        require(connector.getMetadata(session).listSchemaNames(session).equals(List.of("schema_probe")),
                                "Lance metadata did not traverse the actual SPI");
                    } else {
                        // A Worker has no managed catalog authority; initialize its decoding interfaces only.
                        require(connector.getMetadata(session) != null, "Worker metadata service did not initialize");
                    }
                    var codec = connector.getOutputHandleCodec();
                    require(codec.codecVersion() > 0 && codec.typeUrl().contains("lance"),
                            "Lance output codec did not initialize");
                    require(connector.getSplitManager() != null, "Lance split manager did not initialize");
                } finally {
                    connector.shutdown();
                }
                require(Thread.currentThread().getContextClassLoader() == caller,
                        "Connector invocation did not restore host context");
            }
            System.out.println("Isolated Lance artifact and metadata SPI verified: " + role);
        }
    }
}
"""


PAIMON_MODULE = Path("pangrova-connector/pangrova-connector-paimon")
ICEBERG_MODULE = Path("pangrova-connector/pangrova-connector-iceberg")
ISOLATED_CATALOG_PROBE = """import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.types.enums.PangrovaType;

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

    private static void verifyPrivatePaimonService(ConnectorPluginInventory inventory, ClassLoader owner) {
        // This exact artifact-scoped internal service's schema-only SDK call
        // grants no publication or task admission authority.
        try (var service = inventory.acquireService("paimon", PaimonCatalogFormat.class).orElseThrow()) {
            service.call(format -> {
                var plugin = Thread.currentThread().getContextClassLoader();
                require(plugin == owner, "Paimon metadata and private format service have different owners");
                try {
                    require(plugin.loadClass(PaimonCatalogFormat.class.getName()) == PaimonCatalogFormat.class,
                            "Paimon internal format service does not share the host contract");
                } catch (ClassNotFoundException failure) {
                    throw new IllegalStateException("Cannot resolve Paimon format contract", failure);
                }
                var initial = format.initialSchema(DEFINITION, "s3://release-probe/warehouse/events");
                require(initial.objectUri().endsWith("/schema/schema-0") && initial.wire().length > 0,
                        "Actual Paimon SDK did not return an initial schema");
                return null;
            });
        }
    }

    public static void main(String[] args) throws Exception {
        Path pluginRoot = Path.of(args[0]).toRealPath();
        Path pluginArtifact = Path.of(args[1]).toRealPath();
        Format format = Format.valueOf(args[2].toUpperCase(Locale.ROOT));
        Path warehouse = Path.of(args[3]).toRealPath();
        boolean seed = Boolean.parseBoolean(args[4]);
        String sdkVersion = args[5];
        String catalogName = "release_isolated_" + format.provider;
        ClassLoader host = ConnectorPluginInventory.class.getClassLoader();
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try {
            host.loadClass(format.factory);
            throw new IllegalStateException(format + " is still bundled in the candidate host");
        } catch (ClassNotFoundException expected) {
            // Only the actual installed artifact supplies this factory.
        }
        ConnectorSession session = new ConnectorSession() {
            public String getUser() { return "release-probe"; }
            public Optional<String> getCatalog() { return Optional.of(catalogName); }
            public Optional<String> getSchema() { return Optional.empty(); }
            public Map<String, String> getProperties() { return Map.of("tenant_id", "release-probe"); }
            public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
        ClassLoader previousRole = null;
        for (int i = 6; i < args.length; i++) {
            ConnectorRole role = ConnectorRole.valueOf(args[i]);
            ClassLoader owner;
            try (var inventory = ConnectorPluginInventory.open(host, role, Optional.of(pluginRoot))) {
                var factory = inventory.registry().require(format.provider);
                var properties = format.localProperties(warehouse);
                factory.validateConfiguration(properties);
                require(factory.storageContract().provider().equals(format.provider), "Unexpected storage contract");
                var connector = factory.create(catalogName, properties, Optional::empty);
                try {
                    var metadata = connector.getMetadata(session);
                    if (seed) {
                        require(role == ConnectorRole.COORDINATOR, "Only the Coordinator qualification seeds metadata");
                        metadata.createSchema(session, TABLE.schema(), Map.of());
                        metadata.createTable(session, DEFINITION);
                        seed = false;
                    }
                    require(metadata.listSchemaNames(session).contains(TABLE.schema()),
                            "Actual " + format + " filesystem catalog could not reopen the schema");
                    var handle = metadata.getTableHandle(session, TABLE);
                    require(handle != null && metadata.getTableMetadata(session, handle).columns()
                            .equals(DEFINITION.columns()), format + " did not reopen the actual table declaration");
                    // Format-owned handles are returned through the existing shared SPI.
                    // They identify the genuine serving loader without private reflection.
                    owner = handle.getClass().getClassLoader();
                    requirePluginLoader(host, owner, pluginArtifact, format, sdkVersion);
                    require(owner != previousRole && owner != host, "Roles reused a connector loader");
                    previousRole = owner;
                    if (format == Format.PAIMON) verifyPrivatePaimonService(inventory, owner);
                    require(connector.getOutputHandleCodec().codecVersion() > 0
                                    && connector.getSplitManager() != null,
                            format + " did not initialize its runtime SPI");
                } finally {
                    connector.shutdown();
                }
                require(Thread.currentThread().getContextClassLoader() == caller,
                        format + " metadata did not restore host context");
            }
            require(owner.getResource("META-INF/services/" + ConnectorFactory.class.getName()) == null,
                    format + " role did not physically close its installed loader");
            System.out.println("Isolated " + format + " official SDK and local catalog verified: " + role);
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


def connector_role_host(role, role_dir, application, provider):
    names = (role_dir / "classpath.list").read_text().splitlines()
    if application.name not in names or not filecmp.cmp(application, role_dir / application.name, shallow=False):
        raise ValueError(f"{provider} plugin module differs from the staged {role} artifact")
    return [name for name in names if name != application.name]


def stage_connector_plugin(root, closure, provider):
    plugin = root / provider
    plugin.mkdir(parents=True)
    for artifact in closure:
        target = plugin / artifact.name
        try:
            os.link(artifact, target)
        except OSError:
            shutil.copyfile(artifact, target)
    return plugin / closure[0].name


def probe_isolated_connector(role_dir, names, root, plugin_artifact, class_name, source_text, arguments):
    host = os.pathsep.join(str(role_dir / name) for name in names)
    env = dict(os.environ)
    for key in ("CLASSPATH", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
        env.pop(key, None)
    java = str(Path(env["JAVA_HOME"]) / "bin/java") if env.get("JAVA_HOME") else "java"
    with tempfile.TemporaryDirectory(prefix="pangrova-isolated-plugin-probe-") as work:
        source = Path(work) / f"{class_name}.java"
        source.write_text(source_text)
        subprocess.run([java, "-cp", host, str(source), str(root), str(plugin_artifact), *arguments],
                       env=env, cwd=work, check=True, timeout=120)


def lance_runtime_closure(project):
    return connector_runtime_closure(project, LANCE_MODULE, "Lance")


def probe_isolated_lance(role, role_dir, names, root, plugin_artifact):
    probe_isolated_connector(role_dir, names, root, plugin_artifact,
                             "ReleaseIsolatedLanceProbe", ISOLATED_LANCE_PROBE, CONNECTOR_ROLES[role])


def verify_isolated_lance(project, role_dir):
    """Qualify a temporary private candidate using the actual standalone role and module closure."""
    role_dir = role_dir.resolve()
    closure = lance_runtime_closure(project)
    names = connector_role_host("standalone", role_dir, closure[0], "Lance")
    with tempfile.TemporaryDirectory(prefix="pangrova-lance-plugin-candidate-") as work:
        root = Path(work) / "plugins"
        artifact = stage_connector_plugin(root, closure, "lance")
        probe_isolated_lance("standalone", role_dir, names, root, artifact)


def verify_isolated_catalog(project, library, module, provider):
    """Separate actual role inventories, sharing only the SDK-authored local catalog."""
    closure = connector_runtime_closure(project, module, provider.capitalize())
    properties = ET.parse(project / "pom.xml").getroot().find("{*}properties")
    version = properties.findtext(f"{{*}}{provider}.version") if properties is not None else None
    names = {artifact.name for artifact in closure}
    if not version or f"{provider}-core-{version}.jar" not in names:
        raise ValueError(f"Missing pinned {provider} core in independently resolved plugin runtime")
    release = IcebergRelease(project) if provider == "iceberg" else None
    if release is not None:
        # The private Iceberg closure must itself satisfy the official release
        # lock, not merely inherit verification of the bundled host closure.
        release.require_runtime("isolated Iceberg", names)
    with tempfile.TemporaryDirectory(prefix=f"pangrova-{provider}-plugin-candidate-") as work:
        warehouse = Path(work) / "warehouse"
        warehouse.mkdir()
        for role in ("coordinator", "worker", "standalone"):
            role_dir = (library / role).resolve()
            host = connector_role_host(role, role_dir, closure[0], provider.capitalize())
            root = Path(work) / role
            artifact = stage_connector_plugin(root, closure, provider)
            if release is not None:
                for dependency in closure:
                    release.verify(f"isolated Iceberg {role}", artifact.parent / dependency.name)
            probe_isolated_connector(role_dir, host, root, artifact,
                                     "ReleaseIsolatedCatalogProbe", ISOLATED_CATALOG_PROBE,
                                     (provider, str(warehouse), str(role == "coordinator").lower(),
                                      version, *CONNECTOR_ROLES[role]))


def verify_isolated_paimon(project, library):
    verify_isolated_catalog(project, library, PAIMON_MODULE, "paimon")


def verify_isolated_iceberg(project, library):
    verify_isolated_catalog(project, library, ICEBERG_MODULE, "iceberg")


def install_isolated_lance_role(role, role_dir, closure):
    """Stage an installed role candidate, not a temporary second inventory.

    Launchers consume this role's ordered classpath.list. The deployment's existing
    connector.plugin-directory option must select this role's plugins directory.
    The flat regression artifacts are untouched.
    """
    role_dir = role_dir.resolve()
    application = closure[0]
    names = connector_role_host(role, role_dir, application, "Lance")
    root = role_dir / "plugins"
    artifact = stage_connector_plugin(root, closure, "lance")
    # Remove the bundled provider from both the host inventory and role directory.
    # The independently resolved plugin closure now owns the provider artifact.
    manifest = role_dir / "classpath.list"
    replacement = role_dir / "classpath.list.next"
    replacement.write_text("\n".join(names) + "\n")
    replacement.replace(manifest)
    (role_dir / application.name).unlink()
    # Verify the installed location and exact launcher inventory, not a synthesized
    # classpath with exclusions. Failure aborts staging; no bundled fallback.
    installed = (role_dir / "classpath.list").read_text().splitlines()
    probe_isolated_lance(role, role_dir, installed, root, artifact)
    return root


def stage(project, library, qualify_lance=False, install_lance=False, qualify_paimon=False, qualify_iceberg=False):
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
    if qualify_lance:
        verify_isolated_lance(project, library / "standalone")
    if qualify_paimon:
        verify_isolated_paimon(project, library)
    if qualify_iceberg:
        verify_isolated_iceberg(project, library)
    if install_lance:
        closure = lance_runtime_closure(project)
        for role in ROLES:
            install_isolated_lance_role(role, library / role, closure)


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
    parser.add_argument("--qualify-isolated-paimon", action="store_true",
                        help="Verify independently packaged Paimon with the actual Coordinator/Worker/standalone "
                             "role inventories; leave the default release layout unchanged")
    parser.add_argument("--qualify-isolated-iceberg", action="store_true",
                        help="Verify independently packaged official Iceberg against the publisher lock and actual "
                             "role inventories; leave the default release layout unchanged")
    args = parser.parse_args()
    stage(args.project, args.library, args.qualify_isolated_lance, args.install_isolated_lance,
          args.qualify_isolated_paimon, args.qualify_isolated_iceberg)
