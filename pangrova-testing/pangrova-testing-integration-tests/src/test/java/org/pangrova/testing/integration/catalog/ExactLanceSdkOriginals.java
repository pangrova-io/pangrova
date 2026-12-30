package org.pangrova.testing.integration.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Materialize only a selected immutable version for an independent official SDK oracle, never a runtime provider. */
final class ExactLanceSdkOriginals {
    private static final long MIB = 1024L * 1024;
    private static final int WINDOW = 64 * 1024;
    private ExactLanceSdkOriginals() {}

    static Path reopen(AcceptedSourceSnapshot accepted, ExactReceipt manifest, List<ExactReceipt> data,
            ObjectLocation location, ObjectStoreAccessor objects, Path oracleDirectory) throws Exception {
        var root = Files.createDirectory(oracleDirectory);
        assertThat(manifest.uri()).isEqualTo(accepted.datasetUri() + "/" + accepted.manifestRelativePath());
        assertThat(manifest.revision().scopeSha256()).isEqualTo(accepted.exactRevisionScopeSha256());
        assertThat(data).extracting(ExactReceipt::uri).doesNotHaveDuplicates();
        assertThat(manifest.revision().sizeBytes()).isEqualTo(accepted.manifestSize());
        assertThat(Sha256Digests.equalSha256(manifest.sha256(), HexFormat.of()
                .formatHex(accepted.manifestSha256()))).isTrue();
        // Reopen the exact SDK bytes in an isolated test oracle. The V2 reverse-padded version
        // filename is only for the official SDK's local view; no new manifest is serialized.
        assertThat(accepted.namingScheme()).isEqualTo("V2");
        String versionFile = String.format(java.util.Locale.ROOT, "%020d",
                BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE).subtract(BigInteger.valueOf(accepted.version())));
        copyExact(location, objects, manifest, root.resolve("_versions/" + versionFile + ".manifest"), 8 * MIB);
        long total = 0;
        for (var file : data) {
            assertThat(file.uri()).startsWith(accepted.datasetUri() + "/data/");
            assertThat(file.revision().scopeSha256()).isEqualTo(accepted.exactRevisionScopeSha256());
            total = Math.addExact(total, file.revision().sizeBytes());
            assertThat(total).isLessThanOrEqualTo(64 * MIB);
            String path = file.uri().substring(accepted.datasetUri().length() + 1);
            AcceptedSourceSnapshot.requireRelativePath(path);
            copyExact(location, objects, file, root.resolve(path), 64 * MIB);
        }
        return root;
    }

    private static void copyExact(ObjectLocation location, ObjectStoreAccessor objects, ExactReceipt receipt,
            Path destination, long maximum) throws IOException {
        var revision = receipt.revision();
        assertThat(revision.sizeBytes()).isPositive().isLessThanOrEqualTo(maximum);
        assertThat(objects.statRevision(location, revision).size()).isEqualTo(revision.sizeBytes());
        Files.createDirectories(destination.getParent());
        var hash = Sha256Digests.sha256();
        try (var output = Files.newOutputStream(destination, java.nio.file.StandardOpenOption.CREATE_NEW)) {
            for (long offset = 0; offset < revision.sizeBytes();) {
                int length = (int) Math.min(WINDOW, revision.sizeBytes() - offset);
                try (var input = objects.openRevisionRange(location, revision, offset, length)) {
                    byte[] buffer = input.readNBytes(length);
                    assertThat(buffer).hasSize(length);
                    assertThat(input.read()).isEqualTo(-1);
                    output.write(buffer);
                    hash.update(buffer);
                }
                offset += length;
            }
        }
        assertThat(Sha256Digests.equalSha256(receipt.sha256(), HexFormat.of().formatHex(hash.digest()))).isTrue();
    }
}
