package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCompactionCandidateTest {
    private static final String S3 = "s3://bucket/warehouse";
    private static final String OSS = "oss://bucket/warehouse";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("lake", "original", 1);
    private static final String SHA = "0".repeat(64);
    private static final String MEMBERSHIP = "1".repeat(64);

    @Test
    void completeCurrentS3SourceIsOnlyACandidateForTheRecordedPlanner() {
        var current = table(S3, 4, 2, Map.of());
        var observed = new AtomicInteger();
        var metadata = metadata(S3, current, 2, observed);
        var session = LanceSplitManagerTest.session("tenant");

        assertThat(metadata.requiresQualifiedWorkerCompaction(session, current)).isTrue();
        assertThat(metadata.compactionTargetIdentity(session, current)).isEqualTo(current.tableIdentity());
        assertThat(metadata.supportsQualifiedWorkerCompaction(session, current)).isTrue();
        assertThat(CompactionMaintenanceProvider.resolve(metadata, session, current, null)).isEmpty();
        assertThat(observed).hasValue(1);

        var stale = table(S3, 3, 1, Map.of());
        assertThat(metadata.supportsQualifiedWorkerCompaction(session, stale)).isFalse();
        assertThat(observed).hasValue(1);
    }

    @Test
    void absentOrOversizedClosureDoesNotAdvertiseAPlannerCandidate() {
        var current = table(S3, 4, 2, Map.of());
        var observed = new AtomicInteger();
        var session = LanceSplitManagerTest.session("tenant");
        assertThat(metadata(S3, current, 0, observed).supportsQualifiedWorkerCompaction(session, current)).isFalse();
        assertThat(metadata(S3, current, SourceExactClosureAuthority.MAX_SELECTED_MEMBERS + 1L, observed)
                .supportsQualifiedWorkerCompaction(session, current)).isFalse();
        assertThat(observed).hasValue(2);
    }

    @Test
    void unselectedStorageAndSpecializedFamiliesNeverOpenOrdinaryAuthority() {
        var session = LanceSplitManagerTest.session("tenant");
        var ordinary = new LanceMetadata("lake", S3, () -> { throw new AssertionError("unexpected owner"); },
                Optional.empty());
        var oss = new LanceMetadata("lake", OSS, () -> { throw new AssertionError("unexpected owner"); },
                Optional.empty());
        assertThat(ordinary.requiresQualifiedWorkerCompaction(session, table(S3, 0, 1, Map.of()))).isFalse();
        assertThat(ordinary.requiresQualifiedWorkerCompaction(session,
                table(S3, 4, 2, Map.of(LanceManagedBlobDeclaration.MANAGED, "true")))).isFalse();
        assertThat(ordinary.supportsQualifiedWorkerCompaction(session, table(S3, 0, 1, Map.of()))).isFalse();
        assertThat(ordinary.supportsQualifiedWorkerCompaction(session,
                table(S3, 4, 2, Map.of(LanceManagedBlobDeclaration.MANAGED, "true")))).isFalse();
        assertThat(oss.supportsQualifiedWorkerCompaction(session,
                table(OSS, 4, 2, Map.of(LanceManagedBlobDeclaration.MANAGED, "true")))).isFalse();
    }

    @Test
    void ordinaryOssUsesOnlyTheRetainedMaintenanceAuthority() {
        var current = table(OSS, 4, 2, Map.of());
        var observed = new AtomicInteger();
        var metadata = metadata(OSS, current, 2, observed);
        var session = LanceSplitManagerTest.session("tenant");

        var handle = metadata.getCompactionTableHandle(session, current.table(), "LANCE",
                current.tableId(), current.datasetUri());
        assertThat(handle).isEqualTo(current);
        assertThat(metadata.getCompactionTableHandle(session, current.table(), "LANCE",
                "changed", current.datasetUri())).isNull();
        assertThatThrownBy(() -> metadata.getTableHandle(session, current.table()))
                .hasMessageContaining("ordinary snapshot path");
        var source = metadata.selectWorkerCompactionSource(session, handle).orElseThrow();
        assertThat(source.identity()).isEqualTo(current.tableIdentity().orElseThrow());
        assertThat(source.version()).isEqualTo(LanceReadSelection.version(current));
        assertThat(source.recordedPlannerRequired()).isTrue();
        assertThat(metadata.requiresQualifiedWorkerCompaction(session, current)).isTrue();
        assertThat(metadata.compactionTargetIdentity(session, current)).isEqualTo(current.tableIdentity());
        assertThat(observed).hasValue(2);
        assertThat(CompactionMaintenanceProvider.resolve(metadata, session, current, null)).isEmpty();
        assertThatThrownBy(() -> metadata.observeVersion(session, current))
                .hasMessageContaining("ordinary snapshot path");
    }

    @Test
    void staleOrEmptyOssDoesNotFallBackToOrdinaryCompaction() {
        var current = table(OSS, 4, 2, Map.of());
        var stale = table(OSS, 3, 1, Map.of());
        var observed = new AtomicInteger();
        var session = LanceSplitManagerTest.session("tenant");
        var authority = metadata(OSS, current, 0, observed);

        assertThat(authority.selectWorkerCompactionSource(session, current)).isEmpty();
        assertThatThrownBy(() -> authority.selectWorkerCompactionSource(session, stale))
                .hasMessageContaining("no longer current");
        assertThat(authority.requiresQualifiedWorkerCompaction(session, current)).isTrue();
        assertThatThrownBy(() -> authority.compactionTargetIdentity(session, stale))
                .hasMessageContaining("no longer current");
        assertThat(observed).hasValue(1);
    }

    private static LanceMetadata metadata(String warehouse, LanceTableHandle current, long dataObjects,
            AtomicInteger observed) {
        var state = LanceCatalogStore.state(current);
        String manifest = "_pangrova/prepared/" + MEMBERSHIP + ".manifest";
        var source = new AcceptedSourceSnapshot(DEPLOYMENT, current.tenantId(), current.tableId(), 1,
                current.datasetUri(), current.version(), manifest, new byte[32], current.schemaFence(), 70,
                "V2", MEMBERSHIP, 1, SHA);
        boolean oss = OSS.equals(warehouse);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(source),
                new CatalogObjectMembership.ExactReceipt(source.datasetUri() + "/" + manifest,
                        new ExactObjectRevision(oss ? StorageType.OSS : StorageType.S3, SHA,
                                "warehouse/table/" + manifest, "version", 70), SHA), dataObjects, SHA);
        var compaction = (LanceCompactionAuthority) Proxy.newProxyInstance(
                LanceCompactionAuthority.class.getClassLoader(), new Class<?>[] {LanceCompactionAuthority.class},
                (proxy, method, args) -> {
                    assertThat(oss).isTrue();
                    if (method.getName().equals("findOriginalOssMaintenanceHead")) {
                        return args[0].equals(state.key()) && args[1].equals(state.tableId())
                                && args[2].equals(state.datasetUri()) ? Optional.of(new SourceSnapshot(state, source))
                                : Optional.empty();
                    }
                    assertThat(method.getName()).isEqualTo("reopenOriginalOssMaintenanceSource");
                    ((LanceCompactionAuthority.OssMaintenanceSource) args[0]).requireCurrent(state);
                    observed.incrementAndGet();
                    return new LanceCompactionAuthority.SealedOssMaintenanceSource(
                            new SourceSnapshot(state, source), closure);
                });
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, LanceCompactionAuthority.Provider.class,
                    SourceExactClosureAuthority.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "deployment" -> DEPLOYMENT;
                        case "load" -> {
                            if (oss) throw new UnsupportedOperationException("unexpected ordinary snapshot path");
                            assertThat(args).containsExactly(state.key());
                            yield Optional.of(state);
                        }
                        case "snapshot" -> {
                            if (oss) throw new UnsupportedOperationException("unexpected ordinary snapshot path");
                            yield new SourceSnapshot(state, source);
                        }
                        case "lanceCompactionAuthority" -> compaction;
                        case "acceptedExactClosure" -> {
                            if (oss) throw new AssertionError("OSS maintenance must not borrow the ordinary write seal");
                            assertThat(args).containsExactly(source);
                            observed.incrementAndGet();
                            yield Optional.of(closure);
                        }
                        default -> throw new AssertionError("Unexpected original lookup: " + method);
                    });
        return new LanceMetadata("lake", warehouse, () -> new LanceCatalogStore(authority), Optional.empty());
    }

    private static LanceTableHandle table(String warehouse, long version, long revision, Map<String, String> props) {
        var column = new LanceColumn("id", PangrovaType.INTEGER,
                PangrovaTypeConverter.toType(PangrovaType.INTEGER).getTypeSignature());
        return new LanceTableHandle("lake", "tenant", new SchemaTableName("schema", "table"),
                "table-id", warehouse + "/table", List.of(column), props, new byte[32], version, revision, 2);
    }
}
