package org.pangrova.config;

import org.pangrova.config.constants.MetaDeploymentOptions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Objects;

/** Neutral explicit initial route and credential material; only the actual Meta service grants authority. */
public record MetaDeploymentSettings(String host, int port, byte[] clusterIncarnation, byte[] groupId, byte[] scopeId,
        long ownerEpoch, long directoryRevision, long authorityEpoch, Path rootCa, Path certificateChain,
        Path privateKey, String peerCertificateSha256) {
    private static final int MAX_PORT = 65_535;
    private static final int MAX_IDENTIFIER_BYTES = 128;

    public MetaDeploymentSettings {
        Objects.requireNonNull(host);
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
        return new MetaDeploymentSettings(config.getString(MetaDeploymentOptions.HOST),
                config.getInt(MetaDeploymentOptions.PORT),
                decode(config.getString(MetaDeploymentOptions.CLUSTER)),
                decode(config.getString(MetaDeploymentOptions.GROUP)),
                decode(config.getString(MetaDeploymentOptions.SCOPE)),
                epoch(config.getString(MetaDeploymentOptions.OWNER_EPOCH)),
                epoch(config.getString(MetaDeploymentOptions.DIRECTORY_REVISION)),
                epoch(config.getString(MetaDeploymentOptions.AUTHORITY_EPOCH)),
                path(config, MetaDeploymentOptions.ROOT_CA),
                path(config, MetaDeploymentOptions.CERTIFICATE_CHAIN),
                path(config, MetaDeploymentOptions.PRIVATE_KEY),
                config.getString(MetaDeploymentOptions.PEER_CERTIFICATE_SHA256));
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
