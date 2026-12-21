package org.pangrova.connector.lance.compaction;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedCompactionPlanningFormat;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.SecurityContext;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceSdkRecordedCompactionPlanningTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "a".repeat(64);
    private static final String SCHEMA = "b".repeat(64);
    private static final String MEMBERSHIP = "c".repeat(64);
    private static final String PLAN = "d".repeat(64);
    private static final long MIB = 1024 * 1024;

    @Test
    void preservesPinnedWorkerPagesAndRejectsForeignCursorsOrRetiredLeases() {
        var request = request();
        var source = source(request, "a".repeat(64));
        var original = new LanceOrdinaryPlanResult(PLAN,
                List.of(new LanceOrdinaryPlanResult.GroupFact(0, MEMBERSHIP, PLAN, 1, 4, 2)));
        var reads = new AtomicInteger();
        var format = new LanceSdkRecordedCompactionPlanning();
        var lease = format.open(request, originalWorker(source, source, original, reads),
                Map.of("warehouse", ROOT), () -> {});
        var plan = lease.plan(request.run(), request.table(), request.budget(), () -> {});
        assertThat(lease.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {}).groups()).hasSize(1);
        assertThat(reads.get()).isEqualTo(1);
        assertThatThrownBy(() -> lease.nextPage(new CompactionPlanPage.Cursor(plan, 7, Optional.of("other")), () -> {}))
                .hasMessageContaining("original Lance plan cursor");
        assertThat(lease.settlesDurableNoRewrite()).isFalse();
        lease.close();
        assertThatThrownBy(() -> lease.planPages(plan, () -> {})).hasMessageContaining("retired");
    }

    @Test
    void originalWorkerReadingAnotherAcceptedRevisionCannotSupplyThePlan() {
        var request = request();
        var source = source(request, "a".repeat(64));
        var replaced = source(request, "9".repeat(64));
        var actual = new LanceOrdinaryPlanResult(PLAN, List.of());
        assertThatThrownBy(() -> new LanceSdkRecordedCompactionPlanning().open(request,
                originalWorker(source, replaced, actual, new AtomicInteger()), Map.of("warehouse", ROOT), () -> {}))
                .hasMessageContaining("source changed");
    }

    private static LanceRecordedCompactionPlanningFormat.OriginalAccess originalWorker(
            LanceCompactionAuthority.StageSource original, LanceCompactionAuthority.StageSource independentlyReopened,
            LanceOrdinaryPlanResult actual, AtomicInteger reads) {
        return new LanceRecordedCompactionPlanningFormat.OriginalAccess() {
            @Override
            public LanceOrdinaryPlanResult.Prepared prepare(CompactionPlanningRequest request, Runnable own) {
                own.run();
                reads.incrementAndGet();
                var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                        64, 64, 8 * MIB, 0);
                return actual.prepare(request, original, profile);
            }

            @Override
            public LanceCompactionAuthority.StageSource reopen(CompactionPlanningRequest request, Runnable own) {
                own.run();
                return independentlyReopened;
            }
        };
    }

    private static CompactionPlanningRequest request() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setCatalogIncarnationId("owner")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(hex(SCOPE)))).build();
        var version = LanceCompactionAuthority.version("table-id", 4, 5);
        return new CompactionPlanningRequest(new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(),
                "owner", 1, version.token()), new SourceTableKey("tenant", new SchemaTableName("schema", "table")),
                new TableIdentity("LANCE", "table-id", ROOT, SCHEMA),
                new CompactionPlan.Budget(1, 4096, 64, 8 * MIB, 32 * MIB, 8, 8 * MIB), catalog,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build(), 1);
    }

    private static LanceCompactionAuthority.StageSource source(CompactionPlanningRequest request, String digest) {
        String path = "_pangrova/prepared/" + MEMBERSHIP + ".manifest";
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "owner", 1), "tenant",
                "table-id", 1, ROOT, 4, path, hex(digest), hex(SCHEMA), 256, "V2", MEMBERSHIP, 1, SCOPE);
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var manifest = exact(path, 256, digest);
        var data = exact("data/part.lance", 4, SCHEMA);
        var seal = CatalogObjectMembership.verifyExact(scope,
                List.of(new CatalogObjectMembership.Required(data.uri(), 4)).iterator(), List.of(data).iterator());
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(source), manifest, 1, seal.digest(scope));
        return LanceCompactionAuthority.StageSource.complete(source, request, closure, List.of(data));
    }

    private static CatalogObjectMembership.ExactReceipt exact(String relative, long bytes, String digest) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + relative,
                new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/table.lance/" + relative,
                        "version", bytes), digest);
    }

    private static byte[] hex(String value) { return HexFormat.of().parseHex(value); }
}
