package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;

/** Trusted deployment/directory-selected endpoint for one physical group. Never obtained from an untrusted redirect. */
@Internal
public record MetaClientConfig(
        String hostname,
        int port,
        String tlsServerName,
        byte[] clusterIncarnation,
        byte[] groupId,
        Path rootCa,
        Path certificateChain,
        Path privateKey,
        String peerCertificateSha256) {

    private static final int MAX_PORT = 65_535;
    private static final int MAX_SERVER_NAME = 253;
    private static final int MAX_LABEL = 63;

    /** Backward-compatible endpoint whose TLS authority/SNI is the dial hostname. */
    public MetaClientConfig(String hostname, int port, byte[] clusterIncarnation, byte[] groupId, Path rootCa,
            Path certificateChain, Path privateKey, String peerCertificateSha256) {
        this(hostname, port, hostname, clusterIncarnation, groupId, rootCa, certificateChain, privateKey,
                peerCertificateSha256);
    }

    public MetaClientConfig {
        Objects.requireNonNull(hostname);
        Objects.requireNonNull(tlsServerName);
        if (hostname.isBlank() || port <= 0 || port > MAX_PORT) {
            throw new IllegalArgumentException("Invalid Meta endpoint");
        }
        tlsServerName = serverName(tlsServerName);
        clusterIncarnation = identifier(clusterIncarnation);
        groupId = identifier(groupId);
        rootCa = material(rootCa);
        certificateChain = material(certificateChain);
        privateKey = material(privateKey);
        Sha256Digests.requireSha256(peerCertificateSha256, "peerCertificateSha256");
        if (!peerCertificateSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Peer pin must be canonical lowercase SHA-256");
        }
    }

    @Override
    public byte[] clusterIncarnation() { return clusterIncarnation.clone(); }
    @Override
    public byte[] groupId() { return groupId.clone(); }

    boolean matches(MetaRoute route) {
        return Arrays.equals(clusterIncarnation, route.clusterIncarnation())
                && Arrays.equals(groupId, route.groupId());
    }

    private static String serverName(String value) {
        if (value.isEmpty() || value.length() > MAX_SERVER_NAME || value.startsWith(".") || value.endsWith(".")) {
            throw new IllegalArgumentException("Invalid Meta TLS server name");
        }
        for (String label : value.split("\\.", -1)) {
            if (label.isEmpty() || label.length() > MAX_LABEL || label.charAt(0) == '-'
                    || label.charAt(label.length() - 1) == '-') {
                throw new IllegalArgumentException("Invalid Meta TLS server name");
            }
            for (int index = 0; index < label.length(); index++) {
                char character = label.charAt(index);
                if (!(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z'
                        || character >= '0' && character <= '9' || character == '-')) {
                    throw new IllegalArgumentException("Invalid Meta TLS server name");
                }
            }
        }
        return value;
    }

    private static byte[] identifier(byte[] id) {
        Objects.requireNonNull(id);
        if (id.length == 0 || id.length > 128) {
            throw new IllegalArgumentException("Invalid directory identifier");
        }
        return id.clone();
    }

    private static Path material(Path path) {
        Objects.requireNonNull(path);
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new IllegalArgumentException("Meta TLS material is not a readable regular file");
        }
        return path;
    }
}
