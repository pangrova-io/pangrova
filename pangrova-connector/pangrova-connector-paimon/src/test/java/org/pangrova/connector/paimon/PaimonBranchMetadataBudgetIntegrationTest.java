package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonBranchTableHandle;
import org.pangrova.connector.paimon.handle.PaimonBranchTableHandle.BranchDirectory;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SystemTableSplitDetail;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual official Paimon local catalog/branch parity, bounded capture and canonical split evidence. */
class PaimonBranchMetadataBudgetIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "orders");
    private static final long MIB = 1024L * 1024;
    @TempDir java.nio.file.Path warehouse;

    @Test
    void boundedCapturePreservesSdkSelectionLegacyIdentityAndActualTypedSplits() throws Exception {
        try (var catalog = catalog(); var registry = new PaimonSplitRegistry()) {
            var table = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(table.fileIO()).isExactlyInstanceOf(LocalFileIO.class);
            assertThat(PaimonBranchReadBinder.capture(table, limits(1, MIB))).isEmpty();
            for (String name : List.of("zeta", "a..b", "feature beta", "空间")) table.createBranch(name);
            var directory = branchRoot(table);
            Files.createFile(directory.resolve("branch-not-directory"));
            Files.createFile(directory.resolve("unrelated.txt"));
            Files.createDirectory(directory.resolve("unrelated-directory"));
            int examined;
            try (var entries = Files.list(directory)) {
                examined = Math.toIntExact(entries.count());
            }
            var expected = table.branchManager().branches().stream().sorted().toList();
            assertThat(expected).containsExactly("a..b", "feature beta", "zeta", "空间");
            var captured = PaimonBranchReadBinder.capture(table, limits(examined, MIB));
            assertThat(captured).extracting(BranchDirectory::name).containsExactlyElementsOf(expected);
            assertThatThrownBy(() -> PaimonBranchReadBinder.capture(table, limits(examined - 1, MIB)))
                    .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED))
                    .hasMessageContaining("object count budget");
            var transcript = legacyTranscript(table, captured);
            int bytes = transcript.getBytes(StandardCharsets.UTF_8).length;
            assertThat(PaimonBranchReadBinder.capture(table, limits(examined, bytes))).isEqualTo(captured);
            assertThatThrownBy(() -> PaimonBranchReadBinder.capture(table, limits(examined, bytes - 1L)))
                    .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED))
                    .hasMessageContaining("identity bytes budget");

            var metadata = new PaimonMetadata(catalog, "paimon", registry);
            var session = new ReadSession();
            metadata.beginQuery(session);
            var selector = metadata.getTableHandle(session, new SchemaTableName("db", "orders$branches"));
            var bound = metadata.bindRead(session, selector);
            var handle = (PaimonBranchTableHandle) bound.handle();
            assertThat(handle.directories()).isEqualTo(captured);
            assertThat(bound.sourceIdentity()).isEqualTo(Sha256Digests.sha256Hex(transcript));
            assertThat(bound.statistics().rowCount()).isEqualTo(expected.size());
            assertThat(bound.statistics().sourceWorkUnits()).isEqualTo(expected.size());
            var splits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry);
            assertTypedSplits(splits, metadata, session, bound);
            assertThatThrownBy(() -> splits.getBoundSplits(null, session, metadata, bound, DynamicFilter.ALL,
                    Constraint.EMPTY, new SplitPlanningBudget(System.nanoTime() + TimeUnit.SECONDS.toNanos(10), 1)))
                    .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED));

            table.createBranch("later");
            metadata.validateReadBinding(session, bound); // historical selection does not enumerate latest
            assertTypedSplits(splits, metadata, session, bound);
            var newer = metadata.bindRead(session, selector);
            assertThat(newer.sourceIdentity()).isNotEqualTo(bound.sourceIdentity());
            assertThat(((PaimonBranchTableHandle) newer.handle()).directories()).hasSize(expected.size() + 1);
            table.deleteBranch("zeta");
            assertThatThrownBy(() -> metadata.validateReadBinding(session, bound))
                    .hasMessageContaining("Pinned Paimon branch directory is unavailable");
        }
    }

    @Test
    void membershipGenerationDetectsSdkBranchChangesAndCorruptDirectoryRoot() throws Exception {
        try (var catalog = catalog()) {
            var table = (FileStoreTable) catalog.getTable(TABLE);
            var empty = PaimonBranchReadBinder.BranchDirectoryGeneration.observe(table);
            empty.requireUnchanged(table);
            table.createBranch("one");
            assertThatThrownBy(() -> empty.requireUnchanged(table))
                    .hasMessageContaining("generation changed during selection");
            var generation = PaimonBranchReadBinder.BranchDirectoryGeneration.observe(table);
            var selected = PaimonBranchReadBinder.capture(table, limits(10, MIB));
            generation.requireUnchanged(table);
            PaimonBranchReadBinder.requireSameMembership(table, limits(10, MIB), selected);
            table.createBranch("two");
            assertThatThrownBy(() -> generation.requireUnchanged(table))
                    .hasMessageContaining("generation changed during selection");
            assertThatThrownBy(() -> PaimonBranchReadBinder.requireSameMembership(table, limits(10, MIB), selected))
                    .hasMessageContaining("generation changed during selection");
            table.deleteBranch("one");
            table.deleteBranch("two");
            var root = branchRoot(table);
            Files.deleteIfExists(root);
            Files.createFile(root);
            assertThatThrownBy(() -> PaimonBranchReadBinder.capture(table, limits(10, MIB)))
                    .hasMessageContaining("not a real directory");
        }
    }

    @Test
    void unqualifiedLocalFileIoNeverFallsBackToUnboundedSdkListing() throws Exception {
        try (var catalog = catalog()) {
            var table = (FileStoreTable) catalog.getTable(TABLE);
            // A non-official wrapper can change directory visibility and is not the qualified local provider.
            var wrapper = new LocalFileIO() {
                @Override public FileStatus[] listStatus(Path path) throws IOException {
                    throw new AssertionError("Unqualified branch listing must not start");
                }
            };
            var unqualified = FileStoreTableFactory.create(wrapper, table.location(), table.schema(),
                    table.catalogEnvironment());
            assertThatThrownBy(() -> PaimonBranchReadBinder.capture(unqualified, limits(10, MIB)))
                    .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION))
                    .hasMessageContaining("official local filesystem branch manager and FileIO");
        }
    }

    private static void assertTypedSplits(PaimonSplitManager manager, PaimonMetadata metadata,
            ConnectorSession session, ConnectorReadSelection selected) throws IOException {
        var source = manager.getBoundSplits(null, session, metadata, selected, DynamicFilter.ALL,
                Constraint.EMPTY, SplitPlanningBudget.standard());
        var handle = (PaimonBranchTableHandle) selected.handle();
        var encoded = new ArrayList<DataSplit>();
        try {
            while (!source.isFinished()) {
                for (var split : source.getNextBatch(2)) {
                    encoded.add(DataSplit.parseFrom(CanonicalConnectorSplit.from(split).toByteArray()));
                }
            }
        } finally {
            source.close();
        }
        assertThat(encoded).hasSize(handle.directories().size());
        for (int index = 0; index < encoded.size(); index++) {
            var split = encoded.get(index);
            var branch = handle.directories().get(index);
            var detail = split.getFileDetail();
            assertThat(split.getSourceId()).isEqualTo("paimon.db.orders$branches");
            assertThat(split.getSourceSnapshot()).isEqualTo(selected.sourceIdentity());
            assertThat(split.getOpaqueLocation()).isEqualTo(branch.uri());
            assertThat(split.getDataObjectId()).isEqualTo(branch.uri());
            assertThat(split.getLength()).isZero();
            assertThat(detail.getFileFormat()).isEqualTo(FileFormat.FILE_FORMAT_METADATA_DIRECTORY);
            var system = detail.getSystemTable();
            assertThat(system.getKind()).isEqualTo(SystemTableSplitDetail.Kind.PAIMON_BRANCHES);
            assertThat(system.getBranchName()).isEqualTo(branch.name());
            assertThat(system.getDirectoryMtimeMs()).isEqualTo(branch.modificationTimeMillis());
            assertThat(system.getDirectoryDevice()).isEqualTo(branch.device());
            assertThat(system.getDirectoryInode()).isEqualTo(branch.inode());
            assertThat(system.getDirectoryZoneOffsetSeconds()).isEqualTo(branch.zoneOffsetSeconds());
        }
    }

    private Catalog catalog() throws Exception {
        var options = new Options();
        options.setString("warehouse", warehouse.resolve("metadata with 空间").toString());
        var catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", false);
        catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .primaryKey("id").option("bucket", "1").build(), false);
        return catalog;
    }

    private static PaimonSystemReadBinder.Limits limits(int count, long identityBytes) {
        return new PaimonSystemReadBinder.Limits(count, MIB, identityBytes, count);
    }

    private static java.nio.file.Path branchRoot(FileStoreTable table) {
        return java.nio.file.Path.of(table.location().toUri().getPath()).resolve("branch");
    }

    private static String legacyTranscript(FileStoreTable table, List<BranchDirectory> directories) {
        var evidence = new StringBuilder(table.uuid()).append('\0').append(table.location());
        for (var directory : directories) {
            evidence.append('\0').append(directory.name()).append('\0').append(directory.uri())
                    .append('\0').append(directory.modificationTimeMillis()).append('\0').append(directory.device())
                    .append('\0').append(directory.inode()).append('\0').append(directory.zoneOffsetSeconds());
        }
        return evidence.toString();
    }

    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        @Override public String queryId() { return "branch-budget"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Read planning cannot claim query cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
        @Override public String getUser() { return "creator"; }
        @Override public Optional<String> getCatalog() { return Optional.of("paimon"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}
