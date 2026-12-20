package org.pangrova.testing.integration.catalog;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.BigIntVector;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Comparator;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent SDK read oracle over the exact accepted membership, never a public read route or fallback. */
final class OrdinaryAcceptedReadQualification {
    private static final long MIB = 1024L * 1024;
    private static final int WINDOW = 64 * 1024;

    private OrdinaryAcceptedReadQualification() {}

    static void verify(SourceExactClosureAuthority authority, AcceptedSourceSnapshot accepted,
            List<ExactReceipt> originalWinners, ObjectLocation location, ObjectStoreAccessor objects,
            Path oracleDirectory, List<Integer> expectedRows) throws Exception {
        var root = reopen(authority, accepted, originalWinners, location, objects, oracleDirectory);
        assertThat(readOfficialRows(root, accepted.version())).containsExactlyInAnyOrderElementsOf(expectedRows);
    }

    /** Actual Int64 physical type for the independent scalar index cohort. */
    static void verifyI64(SourceExactClosureAuthority authority, AcceptedSourceSnapshot accepted,
            List<ExactReceipt> originalWinners, ObjectLocation location, ObjectStoreAccessor objects,
            Path oracleDirectory, List<Integer> expectedRows) throws Exception {
        var root = reopen(authority, accepted, originalWinners, location, objects, oracleDirectory);
        var expected = expectedRows.stream().map(Integer::longValue).toList();
        assertThat(readOfficialI64Rows(root, accepted.version())).containsExactlyInAnyOrderElementsOf(expected);
    }

    static void verifyText(SourceExactClosureAuthority authority, AcceptedSourceSnapshot accepted,
            List<ExactReceipt> originalWinners, ObjectLocation location, ObjectStoreAccessor objects,
            Path oracleDirectory, List<OrdinaryPublicationNativeProducer.TextRow> expectedRows) throws Exception {
        var root = reopen(authority, accepted, originalWinners, location, objects, oracleDirectory);
        assertThat(readOfficialTextRows(root, accepted.version())).containsExactlyInAnyOrderElementsOf(expectedRows);
    }

    static Path reopen(SourceExactClosureAuthority authority, AcceptedSourceSnapshot accepted,
            List<ExactReceipt> originalWinners, ObjectLocation location, ObjectStoreAccessor objects,
            Path oracleDirectory) throws Exception {
        // The original accepted publication owns this complete seal. A latest HEAD or local copy
        // cannot produce new membership or select a different generation.
        var originalClosure = authority.acceptedExactClosure(accepted).orElseThrow();
        var ordered = originalWinners.stream().sorted(Comparator.comparing(ExactReceipt::uri)).toList();
        assertThat(originalClosure.dataObjects()).isEqualTo(ordered.size());
        var selected = authority.selectAcceptedExactMembers(accepted, ordered.stream()
                .map(file -> new Required(file.uri(), file.revision().sizeBytes())).toList());
        assertThat(selected.receipts()).containsExactlyElementsOf(ordered);
        assertThat(selected.closure().manifest()).isEqualTo(originalClosure.manifest());
        assertThat(Sha256Digests.equalSha256(selected.selectedMembershipSha256(),
                originalClosure.dataMembershipSha256())).isTrue();

        var root = Files.createDirectory(oracleDirectory);
        var manifest = originalClosure.manifest();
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
        for (var file : selected.receipts()) {
            total = Math.addExact(total, file.revision().sizeBytes());
            assertThat(total).isLessThanOrEqualTo(64 * MIB);
            String path = file.uri().substring(accepted.datasetUri().length() + 1);
            AcceptedSourceSnapshot.requireRelativePath(path);
            copyExact(location, objects, file, root.resolve(path), 64 * MIB);
        }
        return root;
    }

    static java.util.Map<Long, Integer> stableRows(Path root, long version, long expectedRows) throws Exception {
        var rows = new java.util.TreeMap<Long, Integer>();
        try (var allocator = new RootAllocator(16 * MIB);
                var sdk = Dataset.open(allocator, root.toString(), new ReadOptions.Builder()
                        .setVersion(Math.toIntExact(version)).build());
                var scan = sdk.newScan(new ScanOptions.Builder().columns(List.of("id"))
                        .withRowId(true).batchSize(2).build());
                var batches = scan.scanBatches()) {
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var values = (IntVector) batch.getVector("id");
                var ids = (org.apache.arrow.vector.UInt8Vector) batch.getVector("_rowid");
                for (int row = 0; row < batch.getRowCount(); row++) {
                    assertThat(ids.isNull(row) || values.isNull(row)).isFalse();
                    assertThat(rows.putIfAbsent(ids.get(row), values.get(row))).isNull();
                }
            }
            assertThat(sdk.countRows()).isEqualTo(expectedRows);
            assertThat(rows.size()).isEqualTo(Math.toIntExact(expectedRows));
        }
        return java.util.Map.copyOf(rows);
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

    static List<Integer> readOfficialRows(Path root, long version) throws Exception {
        var rows = new ArrayList<Integer>();
        try (var allocator = new RootAllocator(16 * MIB);
                var sdk = Dataset.open(allocator, root.toString(), new ReadOptions.Builder()
                        .setVersion(Math.toIntExact(version)).build());
                var scan = sdk.newScan(new ScanOptions.Builder().columns(List.of("id")).batchSize(2).build());
                var batches = scan.scanBatches()) {
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var values = (IntVector) batch.getVector("id");
                for (int row = 0; row < batch.getRowCount(); row++) rows.add(values.get(row));
            }
            assertThat(sdk.countRows()).isEqualTo(rows.size());
        }
        return rows;
    }
    static List<Long> readOfficialI64Rows(Path root, long version) throws Exception {
        var rows = new ArrayList<Long>();
        try (var allocator = new RootAllocator(16 * MIB);
                var sdk = Dataset.open(allocator, root.toString(), new ReadOptions.Builder()
                        .setVersion(Math.toIntExact(version)).build());
                var scan = sdk.newScan(new ScanOptions.Builder().columns(List.of("id")).batchSize(2).build());
                var batches = scan.scanBatches()) {
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                assertThat(batch.getVector("id")).isInstanceOf(BigIntVector.class);
                var values = (BigIntVector) batch.getVector("id");
                for (int row = 0; row < batch.getRowCount(); row++) rows.add(values.get(row));
            }
            assertThat(sdk.countRows()).isEqualTo(rows.size());
        }
        return rows;
    }

    static List<OrdinaryPublicationNativeProducer.TextRow> readOfficialTextRows(Path root, long version)
            throws Exception {
        var rows = new ArrayList<OrdinaryPublicationNativeProducer.TextRow>();
        try (var allocator = new RootAllocator(16 * MIB);
                var sdk = Dataset.open(allocator, root.toString(), new ReadOptions.Builder()
                        .setVersion(Math.toIntExact(version)).build());
                var scan = sdk.newScan(new ScanOptions.Builder()
                        .columns(List.of("id", "payload")).batchSize(11).build());
                var batches = scan.scanBatches()) {
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var ids = (IntVector) batch.getVector("id");
                var values = batch.getVector("payload");
                assertThat(values).isInstanceOfAny(org.apache.arrow.vector.VarCharVector.class,
                        org.apache.arrow.vector.LargeVarCharVector.class);
                for (int row = 0; row < batch.getRowCount(); row++) {
                    var value = values.getObject(row);
                    rows.add(new OrdinaryPublicationNativeProducer.TextRow(ids.get(row),
                            value == null ? null : value.toString()));
                }
            }
            assertThat(sdk.countRows()).isEqualTo(rows.size());
        }
        return rows;
    }
}
