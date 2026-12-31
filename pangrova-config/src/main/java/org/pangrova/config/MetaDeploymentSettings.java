package org.pangrova.config;

import org.pangrova.config.constants.MetaDeploymentOptions;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/** Neutral explicit initial route and credential material; only the actual Meta service grants authority. */
public record MetaDeploymentSettings(String host, int port, String tlsServerName,
        byte[] clusterIncarnation, byte[] groupId, byte[] scopeId,
        long ownerEpoch, long directoryRevision, long authorityEpoch, Path rootCa, Path certificateChain,
        Path privateKey, String peerCertificateSha256) {
    private static final int MAX_PORT = 65_535;
    private static final int MAX_IDENTIFIER_BYTES = 128;
    private static final int MAX_CHAIN_BYTES = 256 * 1024;

    public MetaDeploymentSettings {
        Objects.requireNonNull(host);
        if (tlsServerName == null || tlsServerName.isBlank()) {
            throw new IllegalArgumentException("Missing explicit Meta setting: "
                    + MetaDeploymentOptions.TLS_SERVER_NAME.key());
        }
        if (host.isBlank() || port <= 0 || port > MAX_PORT || ownerEpoch == 0
                || directoryRevision == 0 || authorityEpoch == 0) {
            throw new IllegalArgumentException("invalid selected Meta deployment");
        }
        clusterIncarnation = identifier(clusterIncarnation);
        groupId = identifier(groupId);
        scopeId = identifier(scopeId);
        rootCa = material(rootCa);
        certificateChain = material(certificateChain);
        privateKey = material(privateKey);
        if (peerCertificateSha256 == null || !peerCertificateSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("invalid exact Meta endpoint leaf pin");
        }
    }

    @Override public byte[] clusterIncarnation() { return clusterIncarnation.clone(); }
    @Override public byte[] groupId() { return groupId.clone(); }
    @Override public byte[] scopeId() { return scopeId.clone(); }

    /** Missing or malformed settings fail startup; no default endpoint, credentials or route. */
    public static MetaDeploymentSettings from(PangrovaConfiguration config) {
        return from(config, MetaDeploymentOptions.CERTIFICATE_CHAIN, MetaDeploymentOptions.PRIVATE_KEY);
    }

    /** Coordinator identity selected before publishing the process UUID for Root enrollment. */
    public record CoordinatorIdentity(MetaDeploymentSettings deployment, String leafSha256,
            Path enrollmentReadyDirectory, Optional<SourceProviderIdentity> catalogConfigProvider,
            Optional<SourceProviderIdentity> semanticDefinitionProvider,
            Optional<SourceProviderIdentity> qualityResultProvider) {
        public CoordinatorIdentity {
            Objects.requireNonNull(deployment, "deployment");
            Objects.requireNonNull(catalogConfigProvider, "catalogConfigProvider");
            Objects.requireNonNull(semanticDefinitionProvider, "semanticDefinitionProvider");
            if (leafSha256 == null || !leafSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid Coordinator Meta leaf fingerprint");
            }
            catalogConfigProvider.ifPresent(role -> role.requireRole(
                    MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN, leafSha256));
            semanticDefinitionProvider.ifPresent(role -> role.requireRole(
                    MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN, leafSha256));
            qualityResultProvider.ifPresent(role -> role.requireRole(
                    MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN, leafSha256));
            enrollmentReadyDirectory = enrollmentReadyDirectory.toAbsolutePath();
            if (!Files.isDirectory(enrollmentReadyDirectory, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("Missing Coordinator enrollment directory for "
                        + MetaDeploymentOptions.COORDINATOR_ENROLLMENT_READY_DIRECTORY.key());
            }
        }
    }

    /** Selected only from explicit dedicated material. Pin all participating leaves until channels open. */
    public static final class SourceProviderIdentity {
        private final Path certificateChain;
        private final Path privateKey;
        private final String leafSha256;
        private final String issuerLeafSha256;
        private final String journalLeafSha256;

        private final ConfigOption<String> role;

        private SourceProviderIdentity(PangrovaConfiguration config,
                ConfigOption<String> certificate, ConfigOption<String> privateKeyOption) {
            this.role = certificate;
            var provider = from(config, certificate, privateKeyOption);
            certificateChain = provider.certificateChain();
            privateKey = provider.privateKey();
            Certificate leaf = readLeaf(certificateChain, certificate);
            leafSha256 = fingerprint(leaf);
            var key = leaf.getPublicKey();
            provider.requireSeparateRole(config, key, MetaDeploymentOptions.CERTIFICATE_CHAIN,
                    MetaDeploymentOptions.PRIVATE_KEY);
            issuerLeafSha256 = provider.requireSeparateRole(config, key,
                    MetaDeploymentOptions.AUTHENTICATION_ISSUER_CERTIFICATE_CHAIN,
                    MetaDeploymentOptions.AUTHENTICATION_ISSUER_PRIVATE_KEY).orElseThrow(() ->
                            new IllegalArgumentException("Missing explicit meta.client.authentication-issuer"));
            journalLeafSha256 = provider.requireSeparateRole(config, key,
                    MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_CERTIFICATE_CHAIN,
                    MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_PRIVATE_KEY).orElseThrow(() ->
                            new IllegalArgumentException("Missing explicit meta.client.query-journal-provider"));
            provider.requireSeparateRole(config, key, MetaDeploymentOptions.WORKER_CERTIFICATE_CHAIN,
                    MetaDeploymentOptions.WORKER_PRIVATE_KEY);
            provider.requireSeparateRole(config, key, MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN,
                    MetaDeploymentOptions.TASK_WINDOW_PRIVATE_KEY);
            if (certificate == MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN) {
                provider.requireSeparateRole(config, key,
                        MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN,
                        MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_PRIVATE_KEY);
            }
            if (certificate != MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN) {
                provider.requireSeparateRole(config, key,
                        MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN,
                        MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_PRIVATE_KEY);
            }
        }

        private void requireRole(ConfigOption<String> expected, String coordinator) {
            if (role != expected || leafSha256.equals(coordinator)) {
                throw new IllegalArgumentException("Dedicated Meta provider identity required for " + expected.key());
            }
        }

        /** Select the matching actor enrollment proof before exposing the dedicated channel. */
        public boolean semanticDefinition() {
            return role == MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN;
        }

        public boolean qualityResult() {
            return role == MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN;
        }

        public Path certificateChain() { return certificateChain; }
        public Path privateKey() { return privateKey; }
        public String leafSha256() { return leafSha256; }
        public String issuerLeafSha256() { return issuerLeafSha256; }
        public String journalLeafSha256() { return journalLeafSha256; }
    }

    /** Pins the configured Coordinator certificate for the operator signal and the actual client channel. */
    public CoordinatorIdentity coordinatorIdentity(Path directory) {
        return coordinatorIdentity(directory, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private CoordinatorIdentity coordinatorIdentity(Path directory, Optional<SourceProviderIdentity> catalog,
            Optional<SourceProviderIdentity> definitions, Optional<SourceProviderIdentity> results) {
        var leaf = readLeaf(certificateChain, MetaDeploymentOptions.CERTIFICATE_CHAIN);
        return new CoordinatorIdentity(this, fingerprint(leaf), directory, catalog, definitions, results);
    }

    /** Rejects partial Meta configuration before opening any Coordinator resources. */
    public static Optional<CoordinatorIdentity> selectCoordinator(PangrovaConfiguration config) {
        if (config.getOptional(MetaDeploymentOptions.HOST).isEmpty()) {
            if (config.toMap().keySet().stream().anyMatch(key -> key.startsWith("meta.client."))) {
                throw new IllegalArgumentException("Partial meta.client configuration requires meta.client.host");
            }
            return Optional.empty();
        }
        var deployment = from(config);
        var option = MetaDeploymentOptions.COORDINATOR_ENROLLMENT_READY_DIRECTORY;
        String value = required(config, option);
        if (value.isBlank()) throw new IllegalArgumentException("Missing explicit Meta setting: " + option.key());
        boolean writer = config.toMap().keySet().stream()
                .anyMatch(key -> key.startsWith("meta.client.catalog-config-provider."));
        boolean definitions = config.toMap().keySet().stream()
                .anyMatch(key -> key.startsWith("meta.client.semantic-definition-provider."));
        boolean results = config.toMap().keySet().stream()
                .anyMatch(key -> key.startsWith("meta.client.quality-result-provider."));
        return Optional.of(deployment.coordinatorIdentity(Path.of(value),
                writer ? Optional.of(new SourceProviderIdentity(config,
                        MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN,
                        MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_PRIVATE_KEY)) : Optional.empty(),
                definitions ? Optional.of(new SourceProviderIdentity(config,
                        MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN,
                        MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_PRIVATE_KEY)) : Optional.empty(),
                results ? Optional.of(new SourceProviderIdentity(config,
                        MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN,
                        MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_PRIVATE_KEY)) : Optional.empty()));
    }

    /** Identity captured at role selection and required for both the enrollment signal and the mTLS channel. */
    public record WorkerIdentity(MetaDeploymentSettings deployment, String leafSha256) {}

    /** Selects the dedicated Worker identity whenever the host config contains any Meta client setting. */
    public static Optional<WorkerIdentity> selectWorker(PangrovaConfiguration config) {
        if (config.toMap().keySet().stream().noneMatch(key -> key.startsWith("meta.client."))) {
            return Optional.empty();
        }
        var worker = from(config, MetaDeploymentOptions.WORKER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.WORKER_PRIVATE_KEY);
        Certificate leaf = readLeaf(worker.certificateChain(), MetaDeploymentOptions.WORKER_CERTIFICATE_CHAIN);
        PublicKey workerKey = leaf.getPublicKey();
        worker.requireSeparateRole(config, workerKey, MetaDeploymentOptions.CERTIFICATE_CHAIN,
                MetaDeploymentOptions.PRIVATE_KEY);
        worker.requireSeparateRole(config, workerKey, MetaDeploymentOptions.AUTHENTICATION_ISSUER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.AUTHENTICATION_ISSUER_PRIVATE_KEY);
        worker.requireSeparateRole(config, workerKey, MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_PRIVATE_KEY);
        worker.requireSeparateRole(config, workerKey, MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_PRIVATE_KEY);
        worker.requireSeparateRole(config, workerKey,
                MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_PRIVATE_KEY);
        worker.requireSeparateRole(config, workerKey,
                MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_PRIVATE_KEY);
        worker.requireSeparateRole(config, workerKey,
                MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.TASK_WINDOW_PRIVATE_KEY);
        return Optional.of(new WorkerIdentity(worker, fingerprint(leaf)));
    }

    /** Independent TaskWindow identity; never reuses the Coordinator or another dedicated role key. */
    public record TaskWindowIdentity(MetaDeploymentSettings deployment, String leafSha256) {}

    /** Selects the dedicated TaskWindow channel whenever the explicit Meta identity is configured. */
    public static Optional<TaskWindowIdentity> selectTaskWindow(PangrovaConfiguration config) {
        if (config.getOptional(MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN).isEmpty()
                && config.getOptional(MetaDeploymentOptions.TASK_WINDOW_PRIVATE_KEY).isEmpty()) {
            return Optional.empty();
        }
        var taskWindow = from(config, MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.TASK_WINDOW_PRIVATE_KEY);
        Certificate leaf = readLeaf(taskWindow.certificateChain(),
                MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN);
        PublicKey key = leaf.getPublicKey();
        taskWindow.requireSeparateRole(config, key, MetaDeploymentOptions.CERTIFICATE_CHAIN,
                MetaDeploymentOptions.PRIVATE_KEY);
        taskWindow.requireSeparateRole(config, key, MetaDeploymentOptions.AUTHENTICATION_ISSUER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.AUTHENTICATION_ISSUER_PRIVATE_KEY);
        taskWindow.requireSeparateRole(config, key, MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_PRIVATE_KEY);
        taskWindow.requireSeparateRole(config, key, MetaDeploymentOptions.WORKER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.WORKER_PRIVATE_KEY);
        taskWindow.requireSeparateRole(config, key, MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.CATALOG_CONFIG_PROVIDER_PRIVATE_KEY);
        taskWindow.requireSeparateRole(config, key,
                MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.SEMANTIC_DEFINITION_PROVIDER_PRIVATE_KEY);
        taskWindow.requireSeparateRole(config, key, MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN,
                MetaDeploymentOptions.QUALITY_RESULT_PROVIDER_PRIVATE_KEY);
        return Optional.of(new TaskWindowIdentity(taskWindow, fingerprint(leaf)));
    }

    /** Leaf fingerprint of an explicitly selected credential chain. */
    public static String leafSha256(Path chain, ConfigOption<String> option) {
        return fingerprint(readLeaf(material(chain), option));
    }

    private static String fingerprint(Certificate leaf) {
        try {
            var digest = MessageDigest.getInstance("SHA-256").digest(leaf.getEncoded());
            return HexFormat.of().formatHex(digest);
        } catch (CertificateException | NoSuchAlgorithmException failure) {
            throw new IllegalStateException("Cannot bind Meta certificate identity", failure);
        }
    }

    private static MetaDeploymentSettings from(PangrovaConfiguration config,
            ConfigOption<String> certificate, ConfigOption<String> key) {
        return new MetaDeploymentSettings(required(config, MetaDeploymentOptions.HOST),
                required(config, MetaDeploymentOptions.PORT),
                required(config, MetaDeploymentOptions.TLS_SERVER_NAME),
                decode(config.getString(MetaDeploymentOptions.CLUSTER)),
                decode(config.getString(MetaDeploymentOptions.GROUP)),
                decode(config.getString(MetaDeploymentOptions.SCOPE)),
                epoch(config.getString(MetaDeploymentOptions.OWNER_EPOCH)),
                epoch(config.getString(MetaDeploymentOptions.DIRECTORY_REVISION)),
                epoch(config.getString(MetaDeploymentOptions.AUTHORITY_EPOCH)),
                path(config, MetaDeploymentOptions.ROOT_CA),
                path(config, certificate),
                path(config, key),
                config.getString(MetaDeploymentOptions.PEER_CERTIFICATE_SHA256));
    }

    private static <T> T required(PangrovaConfiguration config, ConfigOption<T> option) {
        return config.getOptional(option).orElseThrow(
                () -> new IllegalArgumentException("Missing explicit Meta setting: " + option.key()));
    }

    private Optional<String> requireSeparateRole(PangrovaConfiguration config, PublicKey selectedKey,
            ConfigOption<String> certificate, ConfigOption<String> key) {
        if (config.getOptional(certificate).isEmpty() && config.getOptional(key).isEmpty()) {
            return Optional.empty();
        }
        Path otherChain = material(path(config, certificate));
        Path otherKey = material(path(config, key));
        var otherLeaf = readLeaf(otherChain, certificate);
        if (selectedKey.equals(otherLeaf.getPublicKey())) {
            throw new IllegalArgumentException("Meta public key is shared with " + certificate.key());
        }
        try {
            if (Files.isSameFile(privateKey, otherKey)) {
                throw new IllegalArgumentException("Meta private key is shared with " + key.key());
            }
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot verify Meta key separation for " + key.key(), failure);
        }
        return Optional.of(fingerprint(otherLeaf));
    }

    private static Certificate readLeaf(Path chain, ConfigOption<String> option) {
        try (var input = Files.newInputStream(chain)) {
            byte[] bytes = input.readNBytes(MAX_CHAIN_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_CHAIN_BYTES) {
                throw new IllegalArgumentException("Invalid Meta certificate chain size for " + option.key());
            }
            return CertificateFactory.getInstance("X.509").generateCertificate(
                    new ByteArrayInputStream(bytes));
        } catch (IOException | CertificateException failure) {
            throw new IllegalArgumentException("Invalid Meta certificate chain for " + option.key(), failure);
        }
    }

    private static Path path(PangrovaConfiguration config, ConfigOption<String> option) {
        String value = config.getString(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing explicit Meta TLS path: " + option.key());
        }
        return Path.of(value);
    }

    private static byte[] decode(String value) {
        if (value == null || !value.matches("(?:[0-9a-f]{2}){1,128}")) {
            throw new IllegalArgumentException("invalid exact Meta identifier encoding");
        }
        return HexFormat.of().parseHex(value);
    }

    private static byte[] identifier(byte[] value) {
        Objects.requireNonNull(value);
        if (value.length == 0 || value.length > MAX_IDENTIFIER_BYTES) {
            throw new IllegalArgumentException("invalid Meta identifier size");
        }
        return value.clone();
    }

    private static long epoch(String value) {
        if (value == null || !value.matches("[1-9][0-9]{0,19}")) {
            throw new IllegalArgumentException("invalid exact Meta epoch encoding");
        }
        return Long.parseUnsignedLong(value);
    }

    private static Path material(Path path) {
        Objects.requireNonNull(path);
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new IllegalArgumentException("Meta TLS material is unavailable");
        }
        return path;
    }

    @Override public String toString() { return "MetaDeploymentSettings[explicit route, credentials redacted]"; }
}
