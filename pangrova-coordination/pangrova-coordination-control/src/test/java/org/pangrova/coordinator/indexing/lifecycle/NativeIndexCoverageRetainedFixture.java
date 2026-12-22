package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.generation.api.job.SnapshotPinReservation;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.generation.api.page.GenerationPage;
import java.util.List;
import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.INDEX;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.TENANT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.SNAPSHOT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.authority;

/** Test-only connector owner with actual durable PostgreSQL pin reservation. */
final class NativeIndexCoverageRetainedFixture {
    private NativeIndexCoverageRetainedFixture() {}
    static SnapshotPinOwner originalFixturePin() {
        return new SnapshotPinOwner(INDEX, 0, "coverage-original");
    }

    static SnapshotPinProvider priorPinVerifier() {
        return new SnapshotPinProvider() {
            @Override public void pinSnapshot(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {
                throw new AssertionError("Disabled maintenance must not acquire a new pin");
            }
            @Override public void unpinSnapshot(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {
                throw new AssertionError("Disabled maintenance must not release the prior pin directly");
            }
            @Override public void validateSnapshotPin(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {
                assertThat(owner).isEqualTo(originalFixturePin());
                assertThat(snapshot).isEqualTo(SNAPSHOT);
            }
            @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
                return List.of(SNAPSHOT);
            }
            @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(
                    String catalog, String schema, String table, String index) {
                return List.of();
            }
        };
    }

    static void bindOriginalFixtureJob(PostgresGenerationJobStore builds, GenerationJob job,
            GenerationDispatchSpec dispatch, List<GenerationPage> pages) {
        var owner = originalFixturePin();
        var intent = builds.reserveSnapshotPin(new SnapshotPinReservation(
                TENANT, INDEX, 0, owner.attemptId(), job.sourceId(), SNAPSHOT,
                new GenerationSubmissionAuthority(TENANT, "native-builder", authority()), job.createdAt()));
        assertThat(builds.markSnapshotPinPinned(TENANT, intent.pinOwner(), job.createdAt())).isTrue();
        builds.createSnapshotPinnedJob(job, dispatch, pages, intent.pinOwner());
    }
}
