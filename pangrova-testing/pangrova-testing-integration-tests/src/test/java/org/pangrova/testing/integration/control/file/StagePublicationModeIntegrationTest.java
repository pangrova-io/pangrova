package org.pangrova.testing.integration.control.file;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A private job cannot be dispatched to a governed Worker or selected on its queue. */
class StagePublicationModeIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);

    @Test
    void privateExactManifestCannotEnterGovernedSchedulerOrJournal(@TempDir Path work) throws Exception {
        var server = new Server(0);
        server.start();
        try (var meta = MetaFileFixture.stage(work);
                var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider(), "fixture")) {
            meta.startControlPlane(EmbeddedHttpServerFactory.getPort(server));
            var profiles = meta.profiles();
            assertThat(profiles.createIfAbsent(new StorageProfile("profile", StorageType.S3, "test-bucket", "incoming",
                    "https://storage.example", "us-east-1", Map.of(), Map.of()))).isTrue();
            var profile = profiles.getCurrentRevision("profile").orElseThrow();
            var stage = meta.spaces().create(new FileSpaceDefinition(FileSpaceType.STAGE, "lake", "raw", "incoming",
                    true, "profile", "s3://test-bucket/incoming", false, "", USER.principal()), false);
            var table = MetaFileFixture.stageTarget();
            var destination = new StageImportJobStore.Destination(table.tableId().toString(),
                    new StageImportRows.Target("lake", "raw", "events", "file"), table.formatTableUuid(),
                    table.catalogIncarnationId(), table.catalogRevision(), 2);
            var jobs = meta.stageJobs();
            for (var mode : StagePublicationMode.values()) {
                var original = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", stage.id(),
                        stage.updatedAt(), "profile", UUID.fromString(profile.incarnationId()), profile.revision(),
                        destination, Sha256Digests.sha256Hex("root"), mode,
                        StageSourceSelection.discoverCurrent(List.of("file.bin")));
                assertThat(jobs.submit(original, USER).submission()).isEqualTo(original);
            }
            var governed = jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 10);
            var exact = jobs.runnable(StagePublicationMode.EXACT_VERSIONED, 10);
            assertThat(governed).hasSize(1);
            assertThat(exact).hasSize(1).doesNotContainAnyElementsOf(governed);
            assertThat(jobs.find(governed.get(0), "tenant", "alice").orElseThrow().submission().publicationMode())
                    .isEqualTo(StagePublicationMode.GOVERNED_CONTENT);
            var id = exact.get(0);
            var job = jobs.find(id, "tenant", "alice").orElseThrow();
            var anchors = meta.anchors();
            var owner = anchors.tryAcquire(job.submission().executionId(), MetaFileFixture.OWNER,
                    MetaFileFixture.INCARNATION, Duration.ofSeconds(60)).orElseThrow();
            var source = new StageImportManifest.Source("file.bin", "fixture-original", "", 0);
            jobs.discover(id, source, owner);
            var manifest = jobs.sealDiscovery(id, owner).manifest().orElseThrow();
            assertThat(manifest.publicationMode()).isEqualTo(StagePublicationMode.EXACT_VERSIONED);
            var preparation = meta.preparations();
            var planner = new StageImportPreparationDispatcher(meta.publication(),
                    new WorkerManager(new InMemoryWorkerRegistry()), remote, meta::epoch, Optional.empty(), preparation);
            assertThatThrownBy(() -> planner.prepare(manifest, source, USER, owner))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Stage preparation mode differs from immutable manifest");
            assertThat(preparation.open(manifest, USER, owner)).isEmpty();
            assertThat(anchors.yield(owner)).isTrue();
        } finally {
            server.stop();
        }
    }
}
