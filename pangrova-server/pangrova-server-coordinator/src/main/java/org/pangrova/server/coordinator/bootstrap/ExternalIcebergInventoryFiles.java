package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.ExternalMetadataReleaseCohort;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Optional;
import java.util.Set;

/** Only deployment code can find a bounded per-table inventory by its independently signed digest. */
final class ExternalIcebergInventoryFiles {
    private static final int MAX_BYTES = 4 * 1024 * 1024;

    private ExternalIcebergInventoryFiles() {}

    static final class Document {
        private final byte[] bytes;
        private final String sha256;

        private Document(byte[] bytes, String sha256) {
            this.bytes = bytes.clone();
            this.sha256 = sha256;
        }

        byte[] bytes() { return bytes.clone(); }
        String sha256() { return sha256; }
    }

    static Optional<Document> load(Path directory, VerifiedRole verified) throws IOException {
        var bytes = read(directory, verified);
        return bytes.map(value -> new Document(value, verified.externalMetadataArtifact().orElseThrow()
                .immutableInventorySha256().orElseThrow()));
    }

    static Optional<byte[]> read(Path protectedDirectory, VerifiedRole verified) throws IOException {
        var artifact = verified.externalMetadataArtifact().orElseThrow();
        if (artifact.immutableInventorySha256().isEmpty()) return Optional.empty();
        var cohort = ExternalMetadataReleaseCohort.forRole(verified.acceptance().role()).orElseThrow();
        if (!"iceberg".equals(cohort.provider()) || !cohort.name().equals(artifact.cohort())
                || !verified.acceptance().cohorts().equals(Set.of(cohort.name()))) {
            throw new IOException("External Iceberg inventory belongs to a different signed role");
        }
        if (!protectedDirectory.isAbsolute()) {
            throw new IOException("External Iceberg inventory directory must be an absolute deployment path");
        }
        var root = protectedDirectory.normalize();
        var directory = requireProtected(root, true);
        String digest = artifact.immutableInventorySha256().orElseThrow();
        if (!Sha256Digests.isSha256Hex(digest)) throw new IOException("Invalid signed Iceberg inventory digest");

        Path document = root.resolve(digest + ".json");
        var attributes = requireProtected(document, false);
        if (!directory.owner().equals(attributes.owner()) || attributes.size() <= 0 || attributes.size() > MAX_BYTES) {
            throw new IOException("Invalid external Iceberg inventory owner or file size");
        }
        byte[] bytes;
        try (var channel = Files.newByteChannel(document, Set.of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS));
                var input = Channels.newInputStream(channel)) {
            bytes = input.readNBytes(MAX_BYTES + 1);
        }
        if (bytes.length == 0 || bytes.length > MAX_BYTES
                || !Sha256Digests.equalSha256(digest, Sha256Digests.sha256Hex(bytes))) {
            throw new IOException("External Iceberg inventory bytes differ from the signed deployment");
        }
        return Optional.of(bytes);
    }

    private static PosixFileAttributes requireProtected(Path path, boolean directory) throws IOException {
        var attributes = Files.readAttributes(path, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if ((directory ? !attributes.isDirectory() : !attributes.isRegularFile())
                || attributes.permissions().contains(PosixFilePermission.GROUP_WRITE)
                || attributes.permissions().contains(PosixFilePermission.OTHERS_WRITE)) {
            throw new IOException("Unprotected external Iceberg inventory deployment path");
        }
        return attributes;
    }
}
