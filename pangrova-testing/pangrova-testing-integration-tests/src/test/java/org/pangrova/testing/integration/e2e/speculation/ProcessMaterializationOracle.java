package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Physical;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.server.bootstrap.IcebergMembershipArchiveReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

/** Real public CLI, original Meta capture/history and official SDK exact-version membership oracle. */
final class ProcessMaterializationOracle {
    private static final Logger LOG = LoggerFactory.getLogger(ProcessMaterializationOracle.class);

    private ProcessMaterializationOracle() {}

    static UUID assertPublished(IndependentLocalProcesses processes,String name,String kind,UUID base,
            Long... expected)throws Exception{
        var before=processes.publication(name).orElseThrow();
        var active=before.active().orElseThrow();
        var read=processes.query("SELECT id FROM "+name+" ORDER BY id",GRPC_TLS);
        assertThat(read.output().lines().filter(line->line.startsWith("|")).skip(1)
                .map(line->Long.valueOf(line.split("\\|")[1].trim())).toList()).containsExactly(expected);

        return verifyPhysical(processes, name, kind, base, before, active, Optional.of(read.queryId()), table -> {
            var ids = new ArrayList<Long>();
            try (var rows = IcebergGenerics.read(table).useSnapshot(table.currentSnapshot().snapshotId()).build()) {
                for (var row : rows) ids.add(row.get(0, Long.class));
            }
            assertThat(ids).containsExactlyInAnyOrder(expected);
        });
    }

    record AggregateRow(String region, long total) {}

    static UUID assertAggregatePublished(IndependentLocalProcesses processes, String name, String kind,
            Physical previous, List<AggregateRow> expected) throws Exception {
        var base = previous == null ? null : previous.generation().generation();
        var before = processes.publication(name).orElseThrow();
        var active = before.active().orElseThrow();
        var sqlRows = new ArrayList<AggregateRow>();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT region, total FROM " + name)) {
            while (rows.next()) {
                sqlRows.add(new AggregateRow(rows.getString("region"), rows.getLong("total")));
                assertThat(rows.wasNull()).isFalse();
            }
        }
        assertThat(sqlRows).containsExactlyInAnyOrderElementsOf(expected);
        var held = processes.materializationRetained(name, active.id());
        assertThat(held.kind()).isEqualTo(kind);
        assertThat(held.baseGeneration()).isEqualTo(Optional.ofNullable(base));
        if (base != null) {
            var prior = processes.materializationRetained(name, base).selection(1);
            var original = held.selection(2);
            var target = held.selection(1);
            assertThat(original.tableUuid()).isEqualTo(prior.tableUuid()).isEqualTo(target.tableUuid());
            assertThat(original.snapshot()).isEqualTo(prior.snapshot()).isNotEqualTo(target.snapshot());
            assertThat(original.metadata()).isEqualTo(prior.metadata());
            assertThat(original.proofSha256()).isEqualTo(prior.proofSha256());
            assertThat(original.headRevision()).isLessThan(target.headRevision());
            var physicalBase = previous.generation();
            assertThat(held.selection(3).tableUuid()).isEqualTo(physicalBase.tableUuid());
            assertThat(held.selection(3).snapshot()).contains(physicalBase.nativeSnapshot());
        }
        return verifyPhysical(processes, name, kind, base, before, active, Optional.empty(), table -> {
            var actual = new ArrayList<AggregateRow>();
            try (var rows = IcebergGenerics.read(table).useSnapshot(table.currentSnapshot().snapshotId()).build()) {
                for (var row : rows) actual.add(new AggregateRow((String) row.getField("region"),
                        (Long) row.getField("total")));
            }
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        });
    }

    record DecimalRow(long id, BigDecimal amount) {}

    /** Compare exact business values and decimal precision/scale independently
     * through public JDBC and the official Iceberg reader of the same real
     * immutable published generation. */
    static UUID assertDecimalPublished(IndependentLocalProcesses processes, String name, String kind, UUID base,
            int precision, int scale, List<DecimalRow> expected) throws Exception {
        var before = processes.publication(name).orElseThrow();
        var active = before.active().orElseThrow();
        var sqlRows = new ArrayList<DecimalRow>();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id, amount FROM " + name + " ORDER BY id")) {
            while (rows.next()) sqlRows.add(new DecimalRow(rows.getLong("id"), rows.getBigDecimal("amount")));
        }
        assertThat(sqlRows).containsExactlyElementsOf(expected);
        for (var row : sqlRows) {
            if (row.amount() != null) assertThat(row.amount().scale()).isEqualTo(scale);
        }
        return verifyPhysical(processes, name, kind, base, before, active, Optional.empty(), table -> {
            assertThat(table.schema().findField("amount").type())
                    .isEqualTo(org.apache.iceberg.types.Types.DecimalType.of(precision, scale));
            var sdkRows = new ArrayList<DecimalRow>();
            try (var rows = IcebergGenerics.read(table).useSnapshot(table.currentSnapshot().snapshotId()).build()) {
                for (var row : rows) {
                    var amount = (BigDecimal) row.getField("amount");
                    if (amount != null) assertThat(amount.scale()).isEqualTo(scale);
                    sdkRows.add(new DecimalRow((Long) row.getField("id"), amount));
                }
            }
            sdkRows.sort(Comparator.comparingLong(DecimalRow::id));
            assertThat(sdkRows).containsExactlyElementsOf(expected);
        });
    }

    /**
     * Re-open the original immutable SDK metadata even after another generation
     * becomes active. The independent fixture reads the captured provider version
     * and checks its original byte count and digest, never a current catalog head.
     */
    static void assertRetainedDecimalSchema(IndependentLocalProcesses processes, Physical physical,
            int precision, int scale) throws IOException {
        var original = physical.generation().metadata();
        byte[] bytes = processes.readMaterializationObject(
                physical.metadataUri(), original.revision(), original.contentSha256());
        var metadata = TableMetadataParser.read(new InMemoryInputFile(physical.metadataUri(), bytes));
        assertThat(metadata.uuid()).isEqualTo(physical.generation().tableUuid().toString());
        assertThat(metadata.location()).isEqualTo(physical.root());
        assertThat(metadata.currentSnapshot()).isNotNull();
        assertThat(metadata.currentSnapshot().snapshotId()).isEqualTo(physical.generation().nativeSnapshot());
        assertThat(metadata.schema().caseInsensitiveFindField("amount").type())
                .isEqualTo(org.apache.iceberg.types.Types.DecimalType.of(precision, scale));
    }

    @FunctionalInterface
    private interface ExactSdkRows {
        void verify(BaseTable table) throws Exception;
    }

    private static UUID verifyPhysical(IndependentLocalProcesses processes, String name, String kind, UUID base,
            ProcessPublication before, ProcessPublication.Capture active, Optional<String> readQuery,
            ExactSdkRows verify) throws Exception {
        // Unique immutable generations do not roll back: the same exact active
        // generation before/after the SQL query closes the original reader check.
        var physical=processes.materializationPhysical(name,active.id());
        var capture=physical.generation();
        assertThat(capture.generation()).isEqualTo(active.id());
        assertThat(capture.incarnation()).isEqualTo(before.incarnation());
        assertThat(capture.generationRevision()).isEqualTo(active.revision());
        assertThat(capture.tableUuid()).isEqualTo(active.tableUuid());
        assertThat(capture.commitFingerprint()).isEqualTo(active.fingerprint());
        assertThat(capture.metadataLocationSha256()).isEqualTo(active.metadataLocationSha256());
        assertThat(physical.kind()).isEqualTo(kind);
        assertThat(physical.baseGeneration().orElse(null)).isEqualTo(base);

        var route = processes.materializationArchive();
        try (var trust = processes.trustMaterializationArchive();
                var reader = ObjectStoreProviders.openExplicit(route.profile());
                var io = new OriginalFiles(processes, physical,
                        new IcebergMembershipArchiveReader(route, reader, 64L << 20))) {
            var metadata=TableMetadataParser.read(io.newInputFile(physical.metadataUri()));
            assertThat(metadata.uuid()).isEqualTo(capture.tableUuid().toString());
            assertThat(metadata.location()).isEqualTo(physical.root());
            var snapshot=metadata.currentSnapshot();
            assertThat(snapshot).isNotNull();
            assertThat(snapshot.snapshotId()).isEqualTo(capture.nativeSnapshot());
            io.requireOriginal(snapshot.sequenceNumber());
            var manifestList=snapshot.manifestListLocation();
            var manifestHash=io.receipt(manifestList).sha256();
            assertThat(Sha256Digests.sha256Hex(io.read(manifestList))).isEqualTo(manifestHash);
            for(var manifest:snapshot.allManifests(io)) io.read(manifest.path());
            var table=new BaseTable(new StaticTableOperations(metadata,io),name);
            try(var files=table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()){
                for(var task:files){
                    assertThat(task.deletes()).isEmpty();
                    io.receipt(task.file().location());
                }
            }
            verify.verify(table);
            // Querying an apparently readable file is not proof of the whole
            // published generation. Verify that the SDK consumed its exact full roster.
            assertThat(io.receipts.size()).isEqualTo(physical.membership().originalMemberCount());
            var after=processes.materializationPhysical(name,active.id());
            assertThat(after.generation()).isEqualTo(capture);
            if (readQuery.isPresent()) {
                LOG.info("event=materialization_verified queryId={} generation={} attempt={} snapshot={} manifest={}",
                        readQuery.orElseThrow(), capture.generation(), capture.generation(),
                        snapshot.snapshotId(), manifestHash);
            } else {
                LOG.info("event=materialization_decimal_verified readTransport=jdbc generation={} snapshot={} manifest={}",
                        capture.generation(), snapshot.snapshotId(), manifestHash);
            }
            return capture.generation();
        }
    }

    /** All metadata, manifest lists, manifests and data are authorized through
     * the same real immutable Native archive. No provider latest path or JDBC catalog. */
    private static final class OriginalFiles implements FileIO {
        private final transient IndependentLocalProcesses processes;
        private final transient Physical physical;
        private final transient IcebergMembershipArchiveReader archive;
        private final transient MetaCallDeadline deadline;
        private transient Map<String, Receipt> original;
        private final transient Map<String,Receipt> receipts=new HashMap<>();
        private final transient Map<String,byte[]> bytes=new HashMap<>();

        OriginalFiles(IndependentLocalProcesses processes, Physical physical, IcebergMembershipArchiveReader archive) {
            this.processes = processes;
            this.physical = physical;
            this.archive = archive;
            var end = physical.wire().getObservationExpiresAt();
            deadline = MetaCallDeadline.start(Instant.ofEpochSecond(end.getEpochSecond(), end.getNano()), Duration.ofSeconds(5));
        }

        private void current() {
            deadline.requireLive();
        }

        /** Use the SDK sequence from the original metadata. Proof and data credentials are independent. */
        private void requireOriginal(long sequence) throws IOException {
            if (original != null || receipts.size() != 1 || !receipts.containsKey(physical.metadataUri())) {
                throw new IOException("The original SDK metadata must be selected before the row files");
            }
            var roster = archive.original(physical.membership(), sequence, this::current, deadline);
            if (!receipts.get(physical.metadataUri()).equals(roster.get(physical.metadataUri()))) {
                throw new IOException("Changed exact primary in the original publication");
            }
            original = roster;
        }

        private Receipt member(String uri) throws IOException {
            if (original != null) return Optional.ofNullable(original.get(uri))
                    .orElseThrow(() -> new IOException("SDK requested an object outside its exact original publication"));
            if (!physical.metadataUri().equals(uri)) throw new IOException("Expected the primary metadata first");
            return archive.find(physical.membership(), uri, this::current, deadline)
                    .orElseThrow(() -> new IOException("Missing original publication metadata"));
        }

        Receipt receipt(String uri){
            return receipts.computeIfAbsent(uri,key->{
                try {
                    current();
                    var original = member(key);
                    if(!original.uri().equals(key))throw new IOException("Changed original SDK member");
                    if(key.equals(physical.metadataUri())){
                        var metadata=physical.generation().metadata();
                        if(!original.version().equals(metadata.revision().versionId())
                                ||original.bytes()!=metadata.revision().sizeBytes()
                                ||!original.sha256().equals(metadata.contentSha256())){
                            throw new IOException("Native archive primary metadata differs from Meta head");
                        }
                    }
                    return original;
                }catch(IOException failure){throw new UncheckedIOException(failure);}
            });
        }
        byte[] read(String uri){
            return bytes.computeIfAbsent(uri,key->{
                try {
                    var member=receipt(key);
                    var scope=StorageObjectScope.canonical("s3",key);
                    var ref=new ExactObjectRevision(StorageType.S3,member.namespaceId(),
                            scope.getRawPath().substring(1),member.version(),member.bytes());
                    var value=processes.readMaterializationObject(key,ref,member.sha256());
                    current();
                    return value;
                }catch(IOException failure){throw new UncheckedIOException(failure);}
            });
        }
        @Override public InputFile newInputFile(String path){return new InMemoryInputFile(path,read(path));}
        @Override public InputFile newInputFile(String path,long length){
            var file=newInputFile(path);
            if(file.getLength()!=length)throw new IllegalArgumentException("Changed exact SDK member size");
            return file;
        }
        @Override public OutputFile newOutputFile(String path){throw new UnsupportedOperationException("Read-only original SDK oracle");}
        @Override public void deleteFile(String path){throw new UnsupportedOperationException("Read-only original SDK oracle");}
        @Override public void close(){bytes.clear();receipts.clear();original=null;}
    }
}
