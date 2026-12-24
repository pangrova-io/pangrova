package org.pangrova.testing.integration.e2e.speculation;

import org.testcontainers.DockerClientFactory;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.zip.ZipFile;

/** Owns the frozen production classpath, canonical JNI identity and source provenance. */
record LocalRuntimeArtifacts(String coordinatorClasspath, String workerClasspath, Path cliJar,
                             Optional<Path> shuffleExecutable, Path manifestPath,
                             Optional<Path> coordinatorPlugins, Optional<Path> workerPlugins,
                             String manifestSha256, String nativeSha256) {
    static final String HISTORICAL_BLOB_SOURCE = "c45fc83a43efd22dd7f4dcdeb48ade33f9196d55";
    private static final String HISTORICAL = "pangrova.e2e.historical.";
    private static final String ISOLATED_CANDIDATE = "pangrova.e2e.local.isolated-connector-candidate";
    private static final List<String> PRIVATE_CONNECTORS = List.of("iceberg", "lance", "paimon");
    private static final String IMAGE_ID = "pangrova.e2e.image-id";
    private static final String IMAGE_PROVENANCE = "pangrova.e2e.local.image-provenance";
    private static final String SOURCE_COMMIT = "pangrova.e2e.local.source-commit";
    private static final Set<String> IMAGE_KEYS = Set.of("image.id", "source.commit",
            "classifier", "native.sha256", "bundle.sha256", "manifest.sha256");

    /** Select the signing source for the verified packaged or explicitly isolated runtime mode. */
    static String fixtureReleaseSourceCommit() {
        return fixtureReleaseSourceCommit(isolatedCandidate(), System.getProperty(SOURCE_COMMIT),
                System.getProperty("pangrova.e2e.dataset.test-source"));
    }

    static String fixtureReleaseSourceCommit(boolean isolated, String packaged, String linked) {
        if (isolated ? packaged != null : linked != null && !linked.equals(packaged)) {
            throw new IllegalStateException("Fixture signing source differs from the verified runtime mode");
        }
        String source = isolated ? linked : packaged;
        if (source == null || !source.matches("[0-9a-f]{40}")) {
            throw new IllegalStateException("Fixture signing requires the exact runtime source commit");
        }
        return source;
    }

    /** Plain local SDK smoke tests may omit signing. Packaged and isolated modes must not. */
    static Optional<String> optionalFixtureReleaseSourceCommit() {
        if (!imageMode() && !isolatedCandidate()
                && System.getProperty("pangrova.e2e.dataset.test-source") == null) {
            return Optional.empty();
        }
        return Optional.of(fixtureReleaseSourceCommit());
    }

    private static boolean imageMode() {
        return System.getProperty(IMAGE_ID) != null
                || System.getProperty(IMAGE_PROVENANCE) != null
                || System.getProperty(SOURCE_COMMIT) != null;
    }

    private static boolean isolatedCandidate() {
        return switch (System.getProperty(ISOLATED_CANDIDATE, "false")) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalStateException("Invalid local isolated connector candidate property");
        };
    }

    static LocalRuntimeArtifacts fromRequiredProperties() throws Exception {
        boolean isolatedCandidate = isolatedCandidate();
        boolean imageMode = imageMode();
        if (isolatedCandidate && imageMode) {
            throw new IllegalStateException("Use a local Release stage for the isolated connector candidate");
        }
        return verifiedRuntime(Path.of(required("pangrova.e2e.local.lib-dir")),
                Path.of(required("pangrova.e2e.local.native-lib")),
                Path.of(required("pangrova.e2e.local.jar-manifest")), imageMode || isolatedCandidate,
                imageMode ? new ImageOrigin(required(IMAGE_ID), required(SOURCE_COMMIT),
                        Path.of(required(IMAGE_PROVENANCE))) : null);
    }

    private record ImageOrigin(String imageId, String sourceCommit, Path receipt) {}

    /** One immutable prior release. Verify its own image/roles rather than borrowing the current runtime. */
    static LocalRuntimeArtifacts historicalBlobRuntime() throws Exception {
        String source = required(HISTORICAL + "source-commit");
        if (!HISTORICAL_BLOB_SOURCE.equals(source)) {
            throw new IllegalStateException("Historical managed Blob runtime must name the pinned prior source");
        }
        boolean linked = switch (System.getProperty(HISTORICAL + "isolated-connector-candidate", "false")) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalStateException("Invalid historical linked runtime mode");
        };
        if (linked != isolatedCandidate()) {
            throw new IllegalStateException("Historical Blob runtime must preserve the current canonical or linked lane");
        }
        var canonical = verifiedRuntime(Path.of(required(HISTORICAL + "lib-dir")),
                Path.of(required(HISTORICAL + "native-lib")), Path.of(required(HISTORICAL + "jar-manifest")),
                true, new ImageOrigin(required(HISTORICAL + "image-id"), source,
                        Path.of(required(HISTORICAL + "image-provenance"))));
        if (!linked) return canonical;
        Path nativeLibrary = Path.of(required(HISTORICAL + "linked-native-lib")).toRealPath();
        Path linkedDirectory = nativeLibrary.getParent();
        var cache = Files.readAllLines(linkedDirectory.resolve("CMakeCache.txt"));
        if (!Files.readString(linkedDirectory.resolve("source.commit")).strip().equals(source)
                || !cache.contains("CMAKE_BUILD_TYPE:STRING=Release")
                || !cache.contains("PANGROVA_LINK_OSS_READER:BOOL=ON")) {
            throw new IllegalStateException("Historical linked Native artifact lacks its original exact source and build receipt");
        }
        var checksums = byRelativePath(linkedDirectory.resolve("SHA256SUMS"));
        var names = Set.of(nativeLibrary.getFileName().toString(), "CMakeCache.txt", "source.commit",
                "official-sdk.sha256");
        if (!checksums.keySet().equals(names)) {
            throw new IllegalStateException("Historical linked Native artifact lacks its exact complete build receipt");
        }
        for (String name : names) {
            if (!hash(linkedDirectory.resolve(name)).equals(checksums.get(name))) {
                throw new IllegalStateException("Historical linked Native build receipt differs: " + name);
            }
        }
        var candidate = verifiedRuntime(Path.of(required(HISTORICAL + "linked-lib-dir")), nativeLibrary,
                Path.of(required(HISTORICAL + "linked-jar-manifest")), true, null);
        requireLinkedBundleOnly(canonical, candidate);
        return candidate;
    }

    /** Use only prior compiled test fixtures on the already verified prior linked role classpath. */
    static String historicalOssFixtureClasspath(String roleClasspath) throws Exception {
        if (!isolatedCandidate() || !HISTORICAL_BLOB_SOURCE.equals(required(HISTORICAL + "source-commit"))) {
            throw new IllegalStateException("Historical OSS fixture requires the exact pinned prior linked runtime");
        }
        Path root = Path.of(required(HISTORICAL + "oss.fixture-dir")).toRealPath();
        var manifest = byRelativePath(root.resolve("SHA256SUMS"));
        var families = Set.of("org/pangrova/server/coordinator/bootstrap/ManagedBlobQualificationMain",
                "org/pangrova/coordinator/metadata/ManagedBlobRetainedQualification",
                "org/pangrova/server/worker/bootstrap/OssRetainedMediaQualificationWorkerMain");
        if (!Files.readString(root.resolve("source.commit")).strip().equals(HISTORICAL_BLOB_SOURCE)
                || !manifest.containsKey("source.commit")
                || !families.stream().allMatch(name -> manifest.containsKey(name + ".class"))) {
            throw new IllegalStateException("Historical OSS fixture lacks the exact prior compiled class roster");
        }
        for (var entry : manifest.entrySet()) {
            String name = entry.getKey();
            boolean allowed = name.equals("source.commit") || families.stream().anyMatch(family ->
                    name.equals(family + ".class") || (name.startsWith(family + "$")
                            && name.substring(family.length()).matches("[$][A-Za-z0-9_$]+[.]class")));
            Path file = root.resolve(name).normalize();
            if (!allowed || !file.startsWith(root) || !Files.isRegularFile(file)
                    || !file.toRealPath().equals(file) || !hash(file).equals(entry.getValue())) {
                throw new IllegalStateException("Historical OSS fixture differs from original sealed class bytes");
            }
        }
        Set<String> actual = new HashSet<>();
        try (var paths = Files.walk(root)) {
            for (Path file : paths.toList()) {
                if (Files.isSymbolicLink(file)) {
                    throw new IllegalStateException("Historical OSS fixture cannot use symbolic link aliases");
                }
                if (Files.isRegularFile(file) && !file.equals(root.resolve("SHA256SUMS"))) {
                    actual.add(root.relativize(file).toString());
                }
            }
        }
        if (!actual.equals(manifest.keySet())) {
            throw new IllegalStateException("Historical OSS fixture contains unsealed class bytes");
        }
        return roleClasspath + java.io.File.pathSeparator + root;
    }

    private static void requireLinkedBundleOnly(LocalRuntimeArtifacts canonical, LocalRuntimeArtifacts candidate)
            throws Exception {
        Map<String, String> parent = byRelativePath(canonical.manifestPath());
        Map<String, String> linked = byRelativePath(candidate.manifestPath());
        if (!parent.keySet().equals(linked.keySet()) || canonical.nativeSha256().equals(candidate.nativeSha256())) {
            throw new IllegalStateException("Historical linked runtime differs from the original role inventory");
        }
        for (String path : parent.keySet()) {
            String name = Path.of(path).getFileName().toString();
            boolean bundle = name.startsWith("pangrova-bundle-") && name.endsWith("-" + classifier() + ".jar");
            if (parent.get(path).equals(linked.get(path)) == bundle) {
                throw new IllegalStateException("Historical linked runtime may replace only its original classifier JAR");
            }
        }
    }

    private static Map<String, String> byRelativePath(Path manifest) throws Exception {
        Map<String, String> hashes = new HashMap<>();
        for (String line : Files.readAllLines(manifest)) {
            int at = line.indexOf("  ");
            if (at != 64 || hashes.put(line.substring(at + 2), line.substring(0, at)) != null) {
                throw new IllegalStateException("Historical runtime manifest repeats a relative path");
            }
        }
        return Map.copyOf(hashes);
    }

    private static LocalRuntimeArtifacts verifiedRuntime(Path inputLib, Path inputNative, Path inputManifest,
            boolean privateRoles, ImageOrigin origin) throws Exception {
        Platform platform = Platform.current();
        Path lib = inputLib.toRealPath();
        Path nativeLibrary = inputNative.toRealPath();
        if (!nativeLibrary.getFileName().toString().equals(platform.libraryFile())) {
            throw new IllegalStateException("Native library filename does not match local platform");
        }
        byte[] expected;
        try (var input = Files.newInputStream(nativeLibrary)) {
            expected = digest(input);
        }
        String nativeHash = HexFormat.of().formatHex(expected);
        List<Path> jars = jarInventory(lib);
        Path manifestPath = inputManifest.toRealPath();
        Path stage = manifestPath.getParent();
        if (!Files.isSameFile(lib, stage.resolve("lib"))) {
            throw new IllegalStateException("Runtime lib and manifest must share the same staging directory");
        }
        List<Path> cliJars = jarInventory(stage.resolve("cli"));
        Path cli = unique(cliJars, "pangrova-client-cli-", "-exec.jar");
        if (cliJars.size() != 1) throw new IllegalStateException("CLI directory must contain only its executable");
        String manifestHash = hash(manifestPath);
        Path bundle = unique(jars, "pangrova-bundle-",
                "-" + platform.classifier() + ".jar");
        String nativeEntry = nativeEntry();
        verifyOrigin(origin, lib, nativeLibrary, manifestPath, bundle, platform.classifier(),
                nativeEntry, nativeHash, manifestHash);
        var inventory = new ArrayList<>(cliJars);
        inventory.addAll(jars);
        Path coordinator = lib.resolve("coordinator");
        Path worker = lib.resolve("worker");
        var coordinatorJars = roleJars(coordinator, inventory);
        Optional<Path> coordinatorPlugins = Optional.empty();
        if (privateRoles) coordinatorPlugins = Optional.of(rolePlugins(coordinator, inventory));
        var workerJars = roleJars(worker, inventory);
        Optional<Path> workerPlugins = Optional.empty();
        List<Path> standaloneJars = List.of();
        if (privateRoles) {
            workerPlugins = Optional.of(rolePlugins(worker, inventory));
            Path standalone = lib.resolve("standalone");
            standaloneJars = roleJars(standalone, inventory);
            rolePlugins(standalone, inventory);
        }
        Optional<Path> shuffleExecutable = Optional.empty();
        Path shuffle = stage.resolve("shuffle");
        if (Files.exists(shuffle)) {
            var executables = jarInventory(shuffle);
            Path executable = unique(executables, "pangrova-shuffle-service-", "-exec.jar");
            if (executables.size() != 1) {
                throw new IllegalStateException("Shuffle directory must contain only its executable");
            }
            inventory.add(executable);
            shuffleExecutable = Optional.of(executable);
        }
        var archiveHashes = verifyManifest(inventory, manifestPath);
        // One invocation has a single canonical entry and expected JNI hash. Role copies of the
        // same verified archive can share the decompression work, never the manifest check.
        Set<String> verifiedNativeArchives = new HashSet<>();
        verifyNativeEntries(jars, bundle, nativeEntry, expected, archiveHashes, verifiedNativeArchives);
        Path workerBundle = unique(workerJars, "pangrova-bundle-",
                "-" + platform.classifier() + ".jar");
        verifyNativeEntries(workerJars, workerBundle, nativeEntry, expected, archiveHashes, verifiedNativeArchives);
        if (privateRoles) {
            Path standaloneBundle = unique(standaloneJars, "pangrova-bundle-",
                    "-" + platform.classifier() + ".jar");
            verifyNativeEntries(standaloneJars, standaloneBundle, nativeEntry, expected,
                    archiveHashes, verifiedNativeArchives);
        }
        return new LocalRuntimeArtifacts(classpath(coordinatorJars), classpath(workerJars),
                cli, shuffleExecutable, manifestPath, coordinatorPlugins, workerPlugins, manifestHash, nativeHash);
    }

    private static String classpath(List<Path> jars) {
        return String.join(java.io.File.pathSeparator, jars.stream().map(Path::toString).toList());
    }

    private static List<Path> roleJars(Path directory, List<Path> inventory) throws Exception {
        Path list = directory.resolve("classpath.list");
        var jars = jarInventory(directory);
        var ordered = new java.util.LinkedHashSet<Path>();
        for (String name : Files.readAllLines(list)) {
            Path jar = directory.resolve(name);
            if (!name.endsWith(".jar") || name.contains("/") || name.contains(":")
                    || !jars.contains(jar) || !ordered.add(jar)) {
                throw new IllegalStateException("Invalid ordered role classpath entry in " + list + ": " + name);
            }
        }
        if (ordered.size() != jars.size()) {
            throw new IllegalStateException("Ordered role classpath differs from JAR inventory: " + directory);
        }
        inventory.add(list);
        inventory.addAll(jars);
        return List.copyOf(ordered);
    }

    private static Path rolePlugins(Path role, List<Path> inventory) throws Exception {
        Path root = role.resolve("plugins");
        List<Path> directories;
        try (var children = Files.list(root)) {
            directories = children.sorted().toList();
        }
        if (!directories.stream().map(path -> path.getFileName().toString()).toList().equals(PRIVATE_CONNECTORS)) {
            throw new IllegalStateException("Runtime requires all three private plugins in " + role);
        }
        for (Path plugin : directories) {
            var jars = jarInventory(plugin);
            String name = plugin.getFileName().toString();
            String prefix = "pangrova-connector-" + name + "-";
            unique(jars, prefix, ".jar");
            try (var host = Files.list(role)) {
                if (host.anyMatch(file -> file.getFileName().toString().startsWith(prefix))) {
                    throw new IllegalStateException("Private connector also appears on the host classpath: " + name);
                }
            }
            inventory.addAll(jars);
        }
        return root;
    }

    private static List<Path> jarInventory(Path lib) throws Exception {
        try (var paths = Files.list(lib)) {
            List<Path> jars = paths.filter(path -> path.getFileName().toString().endsWith(".jar"))
                    .sorted().toList();
            if (jars.isEmpty()) throw new IllegalStateException("Frozen runtime lib is empty: " + lib);
            return jars;
        }
    }

    private static Map<Path, String> verifyManifest(List<Path> jars, Path manifest) throws Exception {
        List<String> actual = new ArrayList<>();
        Map<Path, String> hashes = new HashMap<>();
        for (Path jar : jars) {
            String digest = hash(jar);
            hashes.put(jar, digest);
            actual.add(digest + "  " + manifest.getParent().relativize(jar));
        }
        if (!Files.readAllLines(manifest).equals(actual)) {
            throw new IllegalStateException("Runtime JARs differ from the frozen SHA-256 manifest");
        }
        return Map.copyOf(hashes);
    }

    private static void verifyNativeEntries(List<Path> jars, Path bundle, String nativeEntry,
            byte[] expected, Map<Path, String> archiveHashes, Set<String> verifiedNativeArchives) throws Exception {
        int matchingEntries = 0;
        for (Path jar : jars) {
            String name = jar.getFileName().toString();
            if (name.endsWith("-exec.jar")) {
                throw new IllegalStateException("Executable JAR cannot be in the service classpath: " + jar);
            }
            if (name.startsWith("original-") || name.contains("-tests.")
                    || name.contains("-native-fixtures.")) {
                throw new IllegalStateException("Test or original JAR in runtime classpath: " + jar);
            }
            try (var zip = new ZipFile(jar.toFile())) {
                var entry = zip.getEntry(nativeEntry);
                if (jar.equals(bundle) && entry == null) {
                    throw new IllegalStateException("Classifier bundle lacks canonical Native entry: " + jar);
                }
                if (entry == null) continue;
                matchingEntries++;
                String archiveHash = archiveHashes.get(jar);
                if (archiveHash == null) throw new IllegalStateException("Native archive missing from manifest: " + jar);
                if (verifiedNativeArchives.contains(archiveHash)) continue;
                byte[] actual;
                try (var input = zip.getInputStream(entry)) {
                    actual = digest(input);
                }
                if (!Arrays.equals(expected, actual)) {
                    throw new IllegalStateException("Stale canonical Native resource in " + jar);
                }
                verifiedNativeArchives.add(archiveHash);
            }
        }
        if (matchingEntries == 0) {
            throw new IllegalStateException("Runtime classpath has no Release Native resource: "
                    + nativeEntry);
        }
    }

    private static void verifyOrigin(ImageOrigin origin, Path lib, Path nativeLibrary, Path manifest, Path bundle,
                                     String classifier, String nativeEntry,
                                     String nativeHash, String manifestHash) throws Exception {
        if (origin == null) {
            verifyReleaseCache(nativeLibrary);
            return;
        }
        String imageId = origin.imageId();
        String sourceCommit = origin.sourceCommit();
        if (!imageId.matches("sha256:[0-9a-f]{64}") || !sourceCommit.matches("[0-9a-f]{40}")) {
            throw new IllegalStateException("Image digest or source commit is not canonical");
        }
        Path receipt = origin.receipt().toRealPath();
        verifyExtractionOwner(lib, nativeLibrary, manifest, receipt, nativeEntry);
        verifyImageReceipt(receipt, bundle, classifier, imageId, sourceCommit, nativeHash, manifestHash);
        verifyDockerIdentity(imageId, sourceCommit);
    }

    private static void verifyReleaseCache(Path nativeLibrary) throws Exception {
        String cache = Files.readString(nativeLibrary.getParent().resolve("CMakeCache.txt"));
        if (!cache.lines().anyMatch(line -> line.equals("CMAKE_BUILD_TYPE:STRING=Release"))) {
            throw new IllegalStateException("The local JNI input is not a Release CMake build");
        }
    }

    private static void verifyExtractionOwner(Path lib, Path nativeLibrary, Path manifest,
                                             Path receipt, String nativeEntry) throws Exception {
        Path stage = receipt.getParent();
        if (!Files.isSameFile(lib, stage.resolve("lib"))
                || !Files.isSameFile(manifest, stage.resolve("runtime.sha256"))
                || !Files.isSameFile(nativeLibrary, stage.resolve("extracted").resolve(nativeEntry))) {
            throw new IllegalStateException("Runtime files do not share the image-extraction owner");
        }
    }

    private static void verifyImageReceipt(Path receipt, Path bundle, String classifier,
                                          String imageId, String sourceCommit,
                                          String nativeHash, String manifestHash) throws Exception {
        Properties evidence = new Properties();
        try (InputStream input = Files.newInputStream(receipt)) {
            evidence.load(input);
        }
        if (!evidence.stringPropertyNames().equals(IMAGE_KEYS)
                || !imageId.equals(evidence.getProperty("image.id"))
                || !sourceCommit.equals(evidence.getProperty("source.commit"))
                || !classifier.equals(evidence.getProperty("classifier"))
                || !nativeHash.equals(evidence.getProperty("native.sha256"))
                || !hash(bundle).equals(evidence.getProperty("bundle.sha256"))
                || !manifestHash.equals(evidence.getProperty("manifest.sha256"))) {
            throw new IllegalStateException("Production image extraction provenance differs from runtime bytes");
        }
    }

    private static void verifyDockerIdentity(String imageId, String sourceCommit) {
        var inspected = DockerClientFactory.instance().client().inspectImageCmd(imageId).exec();
        if (!imageId.equals(inspected.getId()) || inspected.getConfig() == null
                || inspected.getConfig().getLabels() == null
                || !sourceCommit.equals(inspected.getConfig().getLabels()
                        .get("org.opencontainers.image.revision"))) {
            throw new IllegalStateException("Actual Docker image digest or source label differs");
        }
    }

    private static Path unique(List<Path> jars, String prefix, String suffix) {
        var matches = jars.stream().filter(path -> {
            String name = path.getFileName().toString();
            return name.startsWith(prefix) && name.endsWith(suffix);
        }).toList();
        if (matches.size() != 1) {
            throw new IllegalStateException("Expected one runtime JAR " + prefix + "*" + suffix
                    + ", got " + matches);
        }
        return matches.get(0);
    }

    static String nativeEntry() {
        var platform = Platform.current();
        return "META-INF/native/" + platform.resourceOs() + "/" + platform.resourceArch() + "/" + platform.libraryFile();
    }

    static String classifier() { return Platform.current().classifier(); }

    Path roleArtifact(String role) throws Exception {
        var lib = manifestPath.getParent().resolve("lib").resolve(role);
        return unique(jarInventory(lib), "pangrova-server-" + role + "-", ".jar");
    }

    static String hash(Path file) throws Exception {
        try (InputStream input = Files.newInputStream(file)) {
            return HexFormat.of().formatHex(digest(input));
        }
    }

    private static byte[] digest(InputStream input) throws Exception {
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        byte[] chunk = new byte[64 * 1024];
        for (int size; (size = input.read(chunk)) != -1;) {
            sha.update(chunk, 0, size);
        }
        return sha.digest();
    }

    private static String required(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing exact local process fixture input: " + name);
        }
        return value;
    }

    private record Platform(String resourceOs, String resourceArch,
                            String classifier, String libraryFile) {
        static Platform current() {
            String os = System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT);
            String resourceOs;
            String suffix;
            if (os.contains("mac") || os.contains("darwin")) {
                resourceOs = "osx";
                suffix = ".dylib";
            } else if (os.contains("linux")) {
                resourceOs = "linux";
                suffix = ".so";
            } else {
                throw new IllegalStateException("Unsupported local process platform: " + os);
            }
            String arch = System.getProperty("os.arch", "").toLowerCase(java.util.Locale.ROOT);
            String resourceArch = switch (arch) {
                case "aarch64", "arm64" -> "aarch64";
                case "x86_64", "amd64" -> "x86_64";
                default -> throw new IllegalStateException("Unsupported local process arch: " + arch);
            };
            String classifierArch = resourceArch.equals("aarch64") ? "aarch_64" : resourceArch;
            return new Platform(resourceOs, resourceArch, resourceOs + "-" + classifierArch,
                    "libpangrova_native" + suffix);
        }
    }
}
