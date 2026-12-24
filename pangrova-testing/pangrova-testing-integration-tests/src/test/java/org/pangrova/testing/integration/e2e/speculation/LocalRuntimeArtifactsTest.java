package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.YamlConfigLoader;
import org.pangrova.config.constants.ConnectorOptions;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Component checks for admission of frozen local process artifacts; no JNI or Docker is started. */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class LocalRuntimeArtifactsTest {
    private static final String LIB_DIR = "pangrova.e2e.local.lib-dir";
    private static final String NATIVE_LIB = "pangrova.e2e.local.native-lib";
    private static final String JAR_MANIFEST = "pangrova.e2e.local.jar-manifest";
    private static final String ISOLATED = "pangrova.e2e.local.isolated-connector-candidate";
    private static final List<String> CONNECTORS = List.of("iceberg", "lance", "paimon");
    private static final String IMAGE_ID = "pangrova.e2e.image-id";
    private static final String IMAGE_PROVENANCE = "pangrova.e2e.local.image-provenance";
    private static final String SOURCE_COMMIT = "pangrova.e2e.local.source-commit";
    private static final String LINKED_SOURCE_COMMIT = "pangrova.e2e.dataset.test-source";
    private static final String HISTORICAL = "pangrova.e2e.historical.";
    private static final List<String> PROPERTY_NAMES = List.of(LIB_DIR, NATIVE_LIB, JAR_MANIFEST,
            IMAGE_ID, IMAGE_PROVENANCE, SOURCE_COMMIT, ISOLATED, LINKED_SOURCE_COMMIT,
            HISTORICAL + "source-commit", HISTORICAL + "isolated-connector-candidate",
            HISTORICAL + "lib-dir", HISTORICAL + "native-lib", HISTORICAL + "jar-manifest",
            HISTORICAL + "image-id", HISTORICAL + "image-provenance", HISTORICAL + "linked-lib-dir",
            HISTORICAL + "linked-native-lib", HISTORICAL + "linked-jar-manifest", HISTORICAL + "oss.fixture-dir");
    private static final byte[] NATIVE_BYTES = "release-native-bytes".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    @TempDir
    Path directory;

    private final Map<String, String> priorProperties = new HashMap<>();
    private Path libDirectory;
    private Path nativeLibrary;
    private Path manifest;
    private Path bundle;
    private Path cli;
    private Path thinCli;
    private Path worker;
    private String nativeEntry;

    @Test
    void fixtureSigningUsesThePackagedSourceWithoutASeparateLinkedProperty() {
        String source = "a".repeat(40);
        assertThat(LocalRuntimeArtifacts.fixtureReleaseSourceCommit(false, source, null)).isEqualTo(source);
        assertThat(LocalRuntimeArtifacts.fixtureReleaseSourceCommit(false, source, source)).isEqualTo(source);
        assertThatThrownBy(() -> LocalRuntimeArtifacts.fixtureReleaseSourceCommit(false, source, "b".repeat(40)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void onlyTheExplicitlyIsolatedRuntimeCanTakeALinkedSource() {
        String source = "a".repeat(40);
        assertThat(LocalRuntimeArtifacts.fixtureReleaseSourceCommit(true, null, source)).isEqualTo(source);
        assertThatThrownBy(() -> LocalRuntimeArtifacts.fixtureReleaseSourceCommit(false, null, source))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> LocalRuntimeArtifacts.fixtureReleaseSourceCommit(true, source, source))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refusingAMissingOrMalformedSigningSourceDoesNotAffectPackaging() {
        assertThatThrownBy(() -> LocalRuntimeArtifacts.fixtureReleaseSourceCommit(false, null, null))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> LocalRuntimeArtifacts.fixtureReleaseSourceCommit(false, "not-a-sha", null))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> LocalRuntimeArtifacts.fixtureReleaseSourceCommit(true, null, "A".repeat(40)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void historicalRuntimeCannotBorrowCurrentOrUnverifiedPriorDeployment() {
        assertThatThrownBy(LocalRuntimeArtifacts::historicalBlobRuntime)
                .hasMessageContaining("historical.source-commit");
        System.setProperty(HISTORICAL + "source-commit", "a".repeat(40));
        assertThatThrownBy(LocalRuntimeArtifacts::historicalBlobRuntime)
                .hasMessageContaining("pinned prior source");
        System.setProperty(HISTORICAL + "source-commit", LocalRuntimeArtifacts.HISTORICAL_BLOB_SOURCE);
        System.setProperty(HISTORICAL + "isolated-connector-candidate", "wrong");
        assertThatThrownBy(LocalRuntimeArtifacts::historicalBlobRuntime)
                .hasMessageContaining("Invalid historical linked");
        System.setProperty(HISTORICAL + "isolated-connector-candidate", "true");
        assertThatThrownBy(LocalRuntimeArtifacts::historicalBlobRuntime)
                .hasMessageContaining("preserve the current canonical or linked lane");
        System.setProperty(HISTORICAL + "isolated-connector-candidate", "false");
        assertThatThrownBy(LocalRuntimeArtifacts::historicalBlobRuntime)
                .hasMessageContaining("historical.lib-dir");
    }

    @Test
    void historicalOssFixtureRejectsUnsealedOrReplacedClasses() throws Exception {
        System.setProperty(ISOLATED, "true");
        System.setProperty(HISTORICAL + "source-commit", LocalRuntimeArtifacts.HISTORICAL_BLOB_SOURCE);
        var root = Files.createDirectory(directory.resolve("historical-classes"));
        System.setProperty(HISTORICAL + "oss.fixture-dir", root.toString());
        var names = List.of("org/pangrova/server/coordinator/bootstrap/ManagedBlobQualificationMain.class",
                "org/pangrova/server/coordinator/bootstrap/ManagedBlobQualificationMain$Input.class",
                "org/pangrova/coordinator/metadata/ManagedBlobRetainedQualification.class",
                "org/pangrova/server/worker/bootstrap/OssRetainedMediaQualificationWorkerMain.class");
        for (String name : names) {
            var path = root.resolve(name);
            Files.createDirectories(path.getParent());
            Files.writeString(path, name); // Component fixture bytes only; no synthetic runtime is launched.
        }
        Files.writeString(root.resolve("source.commit"), LocalRuntimeArtifacts.HISTORICAL_BLOB_SOURCE);
        var all = new ArrayList<>(names);
        all.add("source.commit");
        var checksums = new ArrayList<String>();
        for (String name : all) checksums.add(hash(root.resolve(name)) + "  " + name);
        Files.write(root.resolve("SHA256SUMS"), checksums);
        assertThat(LocalRuntimeArtifacts.historicalOssFixtureClasspath("actual-role-classpath"))
                .isEqualTo("actual-role-classpath" + java.io.File.pathSeparator + root.toRealPath());
        var extra = Files.writeString(root.resolve("unsealed.class"), "foreign");
        assertThatThrownBy(() -> LocalRuntimeArtifacts.historicalOssFixtureClasspath("actual-role-classpath"))
                .hasMessageContaining("unsealed");
        Files.delete(extra);
        Files.writeString(root.resolve(names.get(0)), "replacement");
        assertThatThrownBy(() -> LocalRuntimeArtifacts.historicalOssFixtureClasspath("actual-role-classpath"))
                .hasMessageContaining("sealed class bytes");
    }

    @Test
    void publicVerificationIsOptionalOnlyForUnsignedPlainLocalRuns() {
        assertThat(LocalRuntimeArtifacts.optionalFixtureReleaseSourceCommit()).isEmpty();

        String revision = "a".repeat(40);
        System.setProperty(IMAGE_ID, "image");
        assertThatThrownBy(LocalRuntimeArtifacts::optionalFixtureReleaseSourceCommit)
                .isInstanceOf(IllegalStateException.class);
        System.setProperty(SOURCE_COMMIT, revision);
        assertThat(LocalRuntimeArtifacts.optionalFixtureReleaseSourceCommit()).contains(revision);

        System.clearProperty(SOURCE_COMMIT);
        System.clearProperty(IMAGE_ID);
        System.setProperty(ISOLATED, "true");
        assertThatThrownBy(LocalRuntimeArtifacts::optionalFixtureReleaseSourceCommit)
                .isInstanceOf(IllegalStateException.class);
        System.setProperty(LINKED_SOURCE_COMMIT, revision);
        assertThat(LocalRuntimeArtifacts.optionalFixtureReleaseSourceCommit()).contains(revision);
    }

    @BeforeEach
    void createFrozenFixture() throws Exception {
        for (String property : PROPERTY_NAMES) {
            priorProperties.put(property, System.getProperty(property));
            System.clearProperty(property);
        }
        directory = directory.toRealPath();
        String os = System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT)
                .contains("mac") ? "osx" : "linux";
        String architecture = System.getProperty("os.arch").toLowerCase(java.util.Locale.ROOT);
        String resourceArch = architecture.equals("arm64") || architecture.equals("aarch64")
                ? "aarch64" : "x86_64";
        String classifierArch = resourceArch.equals("aarch64") ? "aarch_64" : resourceArch;
        String libraryFile = "libpangrova_native" + (os.equals("osx") ? ".dylib" : ".so");
        nativeEntry = "META-INF/native/" + os + "/" + resourceArch + "/" + libraryFile;

        libDirectory = Files.createDirectory(directory.resolve("lib"));
        Path nativeDirectory = Files.createDirectory(directory.resolve("native"));
        nativeLibrary = Files.write(nativeDirectory.resolve(libraryFile), NATIVE_BYTES);
        Files.writeString(nativeDirectory.resolve("CMakeCache.txt"), "CMAKE_BUILD_TYPE:STRING=Release\n");
        bundle = libDirectory.resolve("pangrova-bundle-0.1.0-SNAPSHOT-"
                + os + "-" + classifierArch + ".jar");
        cli = Files.createDirectory(directory.resolve("cli")).resolve("pangrova-client-cli-0.1.0-SNAPSHOT-exec.jar");
        thinCli = libDirectory.resolve("pangrova-client-cli-0.1.0-SNAPSHOT.jar");
        worker = libDirectory.resolve("pangrova-worker-0.1.0-SNAPSHOT.jar");
        writeJar(bundle, Map.of(nativeEntry, NATIVE_BYTES));
        writeJar(cli, Map.of("cli.txt", new byte[] {1}));
        writeJar(thinCli, Map.of("thin-cli.txt", new byte[] {1}));
        writeJar(worker, Map.of(nativeEntry, NATIVE_BYTES));
        stageRole("coordinator", List.of(thinCli));
        stageRole("worker", List.of(worker, bundle));
        manifest = directory.resolve("runtime.sha256");
        refreshManifest();
        System.setProperty(LIB_DIR, libDirectory.toString());
        System.setProperty(NATIVE_LIB, nativeLibrary.toString());
        System.setProperty(JAR_MANIFEST, manifest.toString());
    }

    @AfterEach
    void restoreProperties() {
        for (String property : PROPERTY_NAMES) {
            String value = priorProperties.get(property);
            if (value == null) System.clearProperty(property);
            else System.setProperty(property, value);
        }
    }

    @Test
    void signsTheRunningRoleArtifactsEvenWhenIdenticalArchivesExistInTheSharedLibrary() throws Exception {
        for (String role : List.of("worker", "coordinator")) {
            String name = "pangrova-server-" + role + "-0.1.0-SNAPSHOT.jar";
            Path shared = libDirectory.resolve(name);
            writeJar(shared, Map.of("role.txt", new byte[] {1}));
            Path directory = libDirectory.resolve(role);
            Files.copy(shared, directory.resolve(name));
            Files.writeString(directory.resolve("classpath.list"), name + "\n", java.nio.file.StandardOpenOption.APPEND);
        }
        refreshManifest();

        var artifacts = LocalRuntimeArtifacts.fromRequiredProperties();

        for (String role : List.of("worker", "coordinator")) {
            Path signed = artifacts.roleArtifact(role);
            assertThat(signed).isEqualTo(libDirectory.resolve(role).resolve("pangrova-server-" + role + "-0.1.0-SNAPSHOT.jar"));
            assertThat(Files.isSameFile(signed, libDirectory.resolve(signed.getFileName()))).isFalse();
        }
    }

    @Test
    void admitsMatchingReleaseInventoryWithoutPuttingShadedCliOnMainClasspath() throws Exception {
        LocalRuntimeArtifacts artifacts = LocalRuntimeArtifacts.fromRequiredProperties();

        assertThat(artifacts.nativeSha256()).isEqualTo(hash(nativeLibrary));
        assertThat(artifacts.manifestSha256()).isEqualTo(hash(manifest));
        assertThat(artifacts.manifestPath()).isEqualTo(manifest);
        assertThat(artifacts.cliJar()).isEqualTo(cli);
        assertThat(artifacts.coordinatorClasspath()).isEqualTo(
                libDirectory.resolve("coordinator").resolve(thinCli.getFileName()).toString());
        assertThat(artifacts.workerClasspath().split(java.io.File.pathSeparator)).containsExactly(
                libDirectory.resolve("worker").resolve(worker.getFileName()).toString(),
                libDirectory.resolve("worker").resolve(bundle.getFileName()).toString());
    }

    @Test
    void explicitIsolatedCandidateFreezesAllRolePluginJarsAndConfiguresIndependentProcesses() throws Exception {
        var defaultArtifacts = LocalRuntimeArtifacts.fromRequiredProperties();
        assertThat(defaultArtifacts.coordinatorPlugins()).isEmpty();
        assertThat(defaultArtifacts.workerPlugins()).isEmpty();
        String originalYaml = "worker.id: fixture\n";
        assertThat(IndependentLocalProcesses.roleConfiguration(originalYaml, Optional.empty())).isEqualTo(originalYaml);

        stageRole("standalone", List.of(worker, bundle));
        System.setProperty(ISOLATED, "true");
        for (String role : List.of("coordinator", "worker", "standalone")) {
            for (String connector : CONNECTORS) {
                Path plugin = Files.createDirectories(libDirectory.resolve(role).resolve("plugins").resolve(connector));
                writeJar(plugin.resolve("pangrova-connector-" + connector + "-0.1.0-SNAPSHOT.jar"),
                        Map.of("fixture.txt", new byte[] {1}));
                writeJar(plugin.resolve("ordinary-dependency.jar"), Map.of("fixture.txt", new byte[] {2}));
            }
        }
        refreshManifest();
        var candidate = LocalRuntimeArtifacts.fromRequiredProperties();
        for (var plugins : List.of(candidate.coordinatorPlugins(), candidate.workerPlugins())) {
            assertThat(plugins).isPresent();
            Path config = Files.createTempFile(directory, "role configuration ", ".yml");
            Files.writeString(config, IndependentLocalProcesses.roleConfiguration(originalYaml, plugins));
            var resolved = PangrovaConfiguration.fromYamlWithEnvOverride(YamlConfigLoader.load(config));
            assertThat(ConnectorOptions.pluginDirectory(resolved)).isEqualTo(plugins);
            assertThat(Files.readString(config)).startsWith(originalYaml);
        }
        assertThat(candidate.coordinatorClasspath()).isEqualTo(defaultArtifacts.coordinatorClasspath());
        assertThat(candidate.workerClasspath()).isEqualTo(defaultArtifacts.workerClasspath());
        assertThat(candidate.manifestSha256()).isEqualTo(hash(manifest));
        assertThat(candidate.nativeSha256()).isEqualTo(hash(nativeLibrary));

        Path duplicate = libDirectory.resolve("worker/pangrova-connector-lance-other-version.jar");
        writeJar(duplicate, Map.of("duplicate.txt", new byte[] {3}));
        Files.writeString(libDirectory.resolve("worker/classpath.list"), duplicate.getFileName() + "\n",
                java.nio.file.StandardOpenOption.APPEND);
        refreshManifest();
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("host classpath");
    }

    @Test
    void admitsSeparateShuffleOnlyWhenIncludedInFrozenManifest() throws Exception {
        Path shuffle = Files.createDirectory(directory.resolve("shuffle"))
                .resolve("pangrova-shuffle-service-0.1.0-SNAPSHOT-exec.jar");
        writeJar(shuffle, Map.of("shuffle.txt", new byte[] {1}));
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Runtime JARs differ from the frozen SHA-256 manifest");

        refreshManifest();
        var artifacts = LocalRuntimeArtifacts.fromRequiredProperties();
        assertThat(artifacts.shuffleExecutable()).contains(shuffle);
        assertThat(artifacts.coordinatorClasspath()).doesNotContain(shuffle.toString());
        assertThat(artifacts.workerClasspath()).doesNotContain(shuffle.toString());

        writeJar(shuffle, Map.of("changed.txt", new byte[] {2}));
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Runtime JARs differ from the frozen SHA-256 manifest");
    }

    @Test
    void refusesEachMissingRequiredPath() {
        for (String property : List.of(LIB_DIR, NATIVE_LIB, JAR_MANIFEST)) {
            String configured = System.getProperty(property);
            System.clearProperty(property);
            try {
                assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Missing exact local process fixture input: " + property);
            } finally {
                System.setProperty(property, configured);
            }
        }
    }

    @Test
    void refusesJarBytesChangedAfterFrozenManifest() throws Exception {
        writeJar(worker, Map.of("changed.txt", new byte[] {9}));

        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Runtime JARs differ from the frozen SHA-256 manifest");
    }

    @Test
    void refusesExecutableChangedAfterFrozenManifest() throws Exception {
        writeJar(cli, Map.of("changed-cli.txt", new byte[] {9}));
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Runtime JARs differ from the frozen SHA-256 manifest");
    }

    @Test
    void refusesExecutableInServiceClasspathEvenWithUpdatedManifest() throws Exception {
        Files.copy(cli, libDirectory.resolve(cli.getFileName()));
        refreshManifest();
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Executable JAR cannot be in the service classpath");
    }

    @Test
    void identicalRoleCopiesCannotAuthorizeAChangedWorkerArchive() throws Exception {
        var roleBundle = libDirectory.resolve("worker").resolve(bundle.getFileName());
        assertThat(hash(roleBundle)).isEqualTo(hash(bundle));
        LocalRuntimeArtifacts.fromRequiredProperties();

        writeJar(roleBundle, Map.of(nativeEntry, new byte[] {1, 2, 3}));
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("frozen SHA-256 manifest");
        refreshManifest();
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Stale canonical Native resource in " + roleBundle);
    }

    @Test
    void refusesStaleCanonicalNativeEntryEvenWithUpdatedManifest() throws Exception {
        writeJar(worker, Map.of(nativeEntry, "stale-native".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        refreshManifest();

        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Stale canonical Native resource in " + worker);
    }

    @Test
    void refusesTestsJarEvenWhenIncludedInFrozenManifest() throws Exception {
        writeJar(libDirectory.resolve("pangrova-worker-0.1.0-SNAPSHOT-tests.jar"),
                Map.of("test.txt", new byte[] {1}));
        refreshManifest();

        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Test or original JAR in runtime classpath");
    }

    @Test
    void refusesNonReleaseCmakeCache() throws Exception {
        Files.writeString(nativeLibrary.getParent().resolve("CMakeCache.txt"),
                "CMAKE_BUILD_TYPE:STRING=Debug\n");

        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not a Release CMake build");
    }

    @Test
    void refusesReleasePrefixedBuildTypeRatherThanUsingSubstringAdmission() throws Exception {
        Files.writeString(nativeLibrary.getParent().resolve("CMakeCache.txt"),
                "CMAKE_BUILD_TYPE:STRING=ReleaseWithDebInfo\n");

        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not a Release CMake build");
    }

    @Test
    void refusesIncompleteImageProvenanceWithoutFallingBackToLocalRelease() {
        System.setProperty(IMAGE_ID, "sha256:" + "a".repeat(64));

        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Missing exact local process fixture input: " + SOURCE_COMMIT);
    }

    @Test
    void localSelectionCannotSupplyTheProductionRoleLayout() {
        System.setProperty(IMAGE_ID, "sha256:" + "a".repeat(64));
        System.setProperty(ISOLATED, "true");
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("local Release stage");
    }

    @Test
    void refusesAReorderedRoleListAgainstTheFrozenReceipt() throws Exception {
        Files.write(libDirectory.resolve("worker/classpath.list"),
                List.of(bundle.getFileName().toString(), worker.getFileName().toString()));
        assertThatThrownBy(LocalRuntimeArtifacts::fromRequiredProperties)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("frozen SHA-256 manifest");
    }

    private void stageRole(String role, List<Path> jars) throws Exception {
        var dest = Files.createDirectory(libDirectory.resolve(role));
        for (Path jar : jars) {
            Files.copy(jar, dest.resolve(jar.getFileName()));
        }
        Files.write(dest.resolve("classpath.list"), jars.stream().map(j -> j.getFileName().toString()).toList());
    }

    private void refreshManifest() throws Exception {
        List<String> lines = new ArrayList<>();
        lines.add(hash(cli) + "  " + directory.relativize(cli));
        try (var paths = Files.list(libDirectory)) {
            for (Path jar : paths.filter(path -> path.getFileName().toString().endsWith(".jar"))
                    .sorted().toList()) {
                lines.add(hash(jar) + "  " + directory.relativize(jar));
            }
        }
        boolean isolated = "true".equals(System.getProperty(ISOLATED));
        for (String role : isolated ? List.of("coordinator", "worker", "standalone") : List.of("coordinator", "worker")) {
            Path roleDir = libDirectory.resolve(role);
            Path classpath = roleDir.resolve("classpath.list");
            lines.add(hash(classpath) + "  " + directory.relativize(classpath));
            try (var paths = Files.list(roleDir)) {
                for (Path jar : paths.filter(path -> path.getFileName().toString().endsWith(".jar")).sorted().toList()) {
                    lines.add(hash(jar) + "  " + directory.relativize(jar));
                }
            }
            if (isolated) {
                for (String connector : CONNECTORS) {
                    try (var paths = Files.list(roleDir.resolve("plugins").resolve(connector))) {
                        for (Path jar : paths.sorted().toList()) {
                            lines.add(hash(jar) + "  " + directory.relativize(jar));
                        }
                    }
                }
            }
        }
        Path shuffle = directory.resolve("shuffle");
        if (Files.exists(shuffle)) {
            try (var paths = Files.list(shuffle)) {
                for (Path jar : paths.filter(path -> path.getFileName().toString().endsWith(".jar"))
                        .sorted().toList()) {
                    lines.add(hash(jar) + "  " + directory.relativize(jar));
                }
            }
        }
        Files.writeString(manifest, String.join("\n", lines) + "\n");
    }

    private static void writeJar(Path target, Map<String, byte[]> entries) throws Exception {
        try (var output = new JarOutputStream(Files.newOutputStream(target))) {
            for (var entry : entries.entrySet()) {
                output.putNextEntry(new JarEntry(entry.getKey()));
                output.write(entry.getValue());
                output.closeEntry();
            }
        }
    }

    private static String hash(Path file) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream input = Files.newInputStream(file)) {
            byte[] chunk = new byte[8192];
            for (int length; (length = input.read(chunk)) != -1;) {
                digest.update(chunk, 0, length);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
