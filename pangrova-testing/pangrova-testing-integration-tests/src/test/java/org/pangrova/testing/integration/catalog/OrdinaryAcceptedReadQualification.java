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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Comparator;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent SDK read oracle over the exact accepted membership, never a public read route or fallback. */
public final class OrdinaryAcceptedReadQualification {
    private static final long MIB = 1024L * 1024;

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

        return reopen(accepted, originalClosure.manifest(), selected.receipts(), location, objects, oracleDirectory);
    }

    /** The process fixture supplies the exact receipt set selected by the authorized Meta read. */
    public static Path reopen(AcceptedSourceSnapshot accepted, ExactReceipt manifest, List<ExactReceipt> data,
            ObjectLocation location, ObjectStoreAccessor objects, Path oracleDirectory) throws Exception {
        return ExactLanceSdkOriginals.reopen(accepted, manifest, data, location, objects, oracleDirectory);
    }

    /**
     * Only the OSS stable mutation fixture uses this probe. Java Lance 0.39 cannot read
     * Lance 15 inline deletion vectors. Reopen every generation, including the original
     * parent, with the same pinned SDK over the unmodified accepted manifest and DATA.
     */
    public static java.util.Map<Long, Integer> stableRows(Path root, long version, long expectedRows) throws Exception {
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = root.resolveSibling(root.getFileName() + "-sdk.log");
        var result = root.resolveSibling(root.getFileName() + "-sdk.rows");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import lance, pyarrow as pa, struct, sys
                assert lance.__version__ == "15.0.0", lance.__version__
                version = int(sys.argv[2])
                expected = int(sys.argv[3])
                ds = lance.dataset(sys.argv[1], version=version)
                count = ds.count_rows()
                assert (ds.version, count) == (version, expected), (ds.version, count)
                seen = set()
                addresses = set()
                scan = ds.scanner(columns=["id"], with_row_id=True, with_row_address=True, batch_size=2)
                with open(sys.argv[4], "xb") as output:
                    output.write(struct.pack(">QQ", ds.version, count))
                    for batch in scan.to_batches():
                        assert batch.schema.field("id").type == pa.int32()
                        assert batch.schema.field("_rowid").type == pa.uint64()
                        assert batch.schema.field("_rowaddr").type == pa.uint64()
                        for row in batch.to_pylist():
                            identity, address, value = row["_rowid"], row["_rowaddr"], row["id"]
                            assert None not in (identity, address, value)
                            assert identity not in seen and address not in addresses
                            seen.add(identity)
                            addresses.add(address)
                            output.write(struct.pack(">QQi", identity, address, value))
                assert len(seen) == len(addresses) == count
                print("Official OSS Lance SDK", lance.__version__, "version", ds.version,
                      "live rows", count, "stable IDs", len(seen), "physical addresses", len(addresses))
                """, root.toString(), Long.toString(version), Long.toString(expectedRows), result.toString())
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        try {
            assertThat(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS)).as("OSS SDK probe").isTrue();
            var evidence = Files.readString(report);
            assertThat(process.exitValue()).as("%s", evidence).isZero();
            org.slf4j.LoggerFactory.getLogger(OrdinaryAcceptedReadQualification.class).info("{}", evidence);
        } finally {
            if (process.isAlive()) process.destroyForcibly().waitFor();
        }
        var rows = new java.util.TreeMap<Long, Integer>();
        var addresses = new java.util.HashSet<Long>();
        try (var input = new java.io.DataInputStream(Files.newInputStream(result))) {
            assertThat(input.readLong()).isEqualTo(version);
            assertThat(input.readLong()).isEqualTo(expectedRows);
            for (int row = 0; row < Math.toIntExact(expectedRows); row++) {
                long id = input.readLong();
                assertThat(addresses.add(input.readLong())).isTrue();
                assertThat(rows.putIfAbsent(id, input.readInt())).isNull();
            }
            assertThat(input.read()).isEqualTo(-1);
            assertThat(rows.size()).isEqualTo(Math.toIntExact(expectedRows));
        }
        return java.util.Map.copyOf(rows);
    }

    public static List<Integer> readOfficialRows(Path root, long version) throws Exception {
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
    public static List<Long> readOfficialI64Rows(Path root, long version) throws Exception {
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
