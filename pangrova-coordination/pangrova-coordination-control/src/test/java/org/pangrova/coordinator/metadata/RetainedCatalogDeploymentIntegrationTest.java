package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real catalog repository plus cached plugin handle and SDK splits. No Dataset format qualification is implied. */
class RetainedCatalogDeploymentIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void exactSplitReadDoesNotTrustAStaleLocalDeployment() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        var remote = new PostgresCatalogDeploymentRepository(db);
        var gate = new ReadGate(remote);
        try (var fixture = new ReadBindingSdkFixture(warehouse, db, gate)) {
            ReadBindingSdkFixture.write(fixture.create("retained"), 3);
            var registry = fixture.bootstrap.catalogRegistry();
            var captured = RetainedCatalogDeployment.open(registry, "bound", "tenant");
            assertThat(Sha256Digests.isSha256Hex(captured.fingerprint())).isTrue();
            assertThat(captured.requireExpected(captured.fingerprint())).isSameAs(captured);
            assertThatThrownBy(() -> captured.requireExpected(null))
                    .hasMessageContaining("original catalog deployment digest");
            assertThatThrownBy(() -> captured.requireExpected("unregistered"))
                    .hasMessageContaining("original catalog deployment digest");
            assertThatThrownBy(() -> captured.requireExpected(Sha256Digests.sha256Hex("another-deployment")))
                    .hasMessageContaining("differs from its admitted deployment");
            var binding = new PlanningReadBindingResolver(registry, fixture.session)
                    .resolve("bound", "db", "retained").orElseThrow();
            long snapshot = binding.snapshotId().orElseThrow();
            String source = "bound.db.retained";
            var snapshots = Map.of(source, snapshot);
            var fence = new QuerySession.SnapshotReadFence(source, snapshot, binding.sourceIdentity(),
                    captured.fingerprint(), "a".repeat(64));
            assertThat(fixture.splits(binding, snapshots, Optional.of(fence), Constraint.EMPTY)).isNotEmpty();
            assertThat(fixture.splits(binding, snapshots, Optional.of(fence), Constraint.NONE)).isEmpty();
            captured.verifyCurrent();
            verifySourceSet(fixture, captured, binding);

            var original = remote.getCatalogDescriptor("bound").orElseThrow();
            var revision = advance(original, Set.of("tenant"));
            // Rotate durably between the preflight and postflight of the EMPTY/Constraint.NONE branch.
            gate.onSecondDescriptorRead(() -> remote.saveCatalogDescriptor(revision));
            assertThatThrownBy(() -> fixture.splits(binding, snapshots, Optional.of(fence), Constraint.NONE))
                    .hasMessageContaining("deployment changed");
            // Simulates delayed invalidation. The coordinator still serves the old in-memory descriptor.
            assertThat(registry.getCatalog("bound").getDescriptor().revision()).isEqualTo(original.revision());
            assertThatThrownBy(captured::verifyCurrent).hasMessageContaining("deployment changed");
            assertThatThrownBy(() -> fixture.splits(binding, snapshots, Optional.of(fence), Constraint.EMPTY))
                    .hasMessageContaining("deployment changed");
            assertThatThrownBy(() -> fixture.splits(binding, snapshots, Optional.of(fence), Constraint.NONE))
                    .hasMessageContaining("deployment changed");

            remote.saveCatalogDescriptor(advance(revision, Set.of("another-tenant")));
            assertThatThrownBy(captured::verifyCurrent)
                    .isInstanceOf(org.pangrova.metadata.api.exception.CatalogAccessDeniedException.class);
        }
    }

    /** Two real, independent SDK selections; each stage enumerates only its part of a whole-plan guard. */
    private static void verifySourceSet(ReadBindingSdkFixture fixture, RetainedCatalogDeployment captured,
            ConnectorReadSelection first) throws Exception {
        ReadBindingSdkFixture.write(fixture.create("another"), 2);
        var other = new PlanningReadBindingResolver(fixture.bootstrap.catalogRegistry(), fixture.session)
                .resolve("bound", "db", "another").orElseThrow();
        var a = descriptor("retained", first);
        var b = descriptor("another", other);
        var firstGuard = new QuerySession.RetainedReadSelection(first.snapshotId().orElseThrow(),
                first.sourceIdentity(), captured.fingerprint());
        var otherGuard = new QuerySession.RetainedReadSelection(other.snapshotId().orElseThrow(),
                other.sourceIdentity(), captured.fingerprint());
        var keys = Map.of(a.qualifiedName(), firstGuard.snapshot(), b.qualifiedName(), otherGuard.snapshot());
        var guards = Map.of(a.qualifiedName(), firstGuard, b.qualifiedName(), otherGuard);
        var plannerSession = PlanningSnapshotSelectors.bind(fixture.session, keys);
        var root = new MetadataSchemaBuilder(fixture.bootstrap.metadataService(), fixture.bootstrap.catalogRegistry())
                .buildRootSchema(plannerSession);
        var compiler = new SqlCompiler(new PangrovaPlanner(root, List.of("bound", "db")), new SubstraitConverter(),
                new SubstraitPlanSerializer());
        var join = compiler.optimizeProtectedQuery(compiler.compileForPolicyApplication(
                "SELECT a.id FROM bound.db.retained a JOIN bound.db.another b ON a.id = b.id").toPlannedQuery(), false);
        var fence = QuerySession.SnapshotReadFence.forSources(guards,
                Sha256Digests.sha256Hex(join.serializeValidated(compiler)));
        RetainedScanEvidence.requirePlan(fence, join, compiler);
        var unrelated = QuerySession.SnapshotReadFence.forSources(guards, "a".repeat(64));
        assertThatThrownBy(() -> RetainedScanEvidence.requirePlan(unrelated, join, compiler))
                .hasMessageContaining("plan or selected source changed");
        var sources = List.of(b, a);
        RetainedScanEvidence.requireComplete(fence, sources);
        assertThat(fixture.splits(first, keys, Optional.of(fence), Constraint.EMPTY)).isNotEmpty();
        assertThat(fixture.splits(other, keys, Optional.of(fence), Constraint.EMPTY)).isNotEmpty();
        assertThatThrownBy(() -> RetainedScanEvidence.requireComplete(fence, List.of(a, a))).hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> RetainedScanEvidence.requireComplete(fence, List.of(b))).hasMessageContaining("Incomplete");
        assertThatThrownBy(() -> RetainedScanEvidence.requireComplete(fence, List.of(a, descriptor("another", first))))
                .hasMessageContaining("lost exact source binding");
        var changed = QuerySession.SnapshotReadFence.forSources(Map.of(a.qualifiedName(), firstGuard,
                b.qualifiedName(), new QuerySession.RetainedReadSelection(otherGuard.snapshot(),
                "different-manifest", captured.fingerprint())), "a".repeat(64));
        assertThatThrownBy(() -> fixture.splits(other, keys, Optional.of(changed), Constraint.NONE))
                .hasMessageContaining("lost exact source binding");
    }

    private static SplitSourceDescriptor descriptor(String table,
            ConnectorReadSelection selected) {
        return new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("bound", "db", table)), Constraint.EMPTY, selected.declaration().metadata().columns(), Optional.of(selected));
    }

    /** All operations hit the real PG repository; only the instant of the peer's CAS is controlled. */
    private static final class ReadGate implements CatalogDeploymentRepository {
        private final CatalogDeploymentRepository delegate;
        private Runnable rotation;
        private int remaining;

        ReadGate(CatalogDeploymentRepository delegate) { this.delegate = delegate; }

        synchronized void onSecondDescriptorRead(Runnable action) {
            rotation = action;
            remaining = 2;
        }

        @Override public synchronized Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            if (rotation != null && --remaining == 0) {
                var action = rotation;
                rotation = null;
                action.run();
            }
            return delegate.getCatalogDescriptor(name);
        }
        @Override public Optional<CatalogDeploymentIdentity> findCurrentDeployment(String name) {
            return delegate.findCurrentDeployment(name);
        }
        @Override public void saveCatalogDescriptor(CatalogDescriptor value) { delegate.saveCatalogDescriptor(value); }
        @Override public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String id, long rev) {
            return delegate.findCatalogDescriptorRevision(name, id, rev);
        }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity identity) {
            return delegate.deleteCatalogDescriptor(identity);
        }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() {
            return delegate.listAllCatalogDescriptors();
        }
    }

    private static CatalogDescriptor advance(CatalogDescriptor old, Set<String> tenants) {
        return new CatalogDescriptor(old.name(), old.type(), old.provider(), old.state(), old.properties(),
                old.comment(), tenants, old.incarnationId(), old.revision() + 1);
    }
}
