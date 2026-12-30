package org.pangrova.testing.integration.control.file;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageImportAccess.FrozenReadIdentity;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.server.coordinator.bootstrap.TrustedExactStageRelease;
import org.pangrova.server.coordinator.embedding.EmbeddedCoordinator;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Observes the terminal publication evidence left by the real qualified Native Stage deployment. */
public final class FrozenStagePublicationAssertions {
    private FrozenStagePublicationAssertions() {}

    public record RetainedSource(String sourceSha256, String provider, String scopeSha256, String key, String version,
            String contentSha256, long bytes, String locatorSha256) {}

    public record Published(String childId, String fingerprint, long version, String manifestSha256,
            String sourceManifestSha256, StageImportStore.FrozenNativeClaim nativeClaim, List<RetainedSource> sources) {}

    /** The real embedded Coordinator authenticates the original request; assertions cannot submit SQL themselves. */
    static void submitAndAwait(EmbeddedCoordinator coordinator, TrustedExactStageRelease role,
            AuthenticationRequest authentication, StageImportRequest request, StageImportJobStore jobs,
            String tenant, String principal, Duration timeout) throws InterruptedException {
        if (timeout.isZero() || timeout.isNegative()) throw new IllegalArgumentException("Invalid fixture deadline");
        coordinator.submitExactStagePreparation(role, authentication, request);
        long start = System.nanoTime();
        long budget = timeout.toNanos();
        for (;;) {
            var job = jobs.find(request.importId(), tenant, principal).orElseThrow();
            if (job.terminal().isPresent()) {
                assertThat(job.terminal()).contains(StageImportTerminal.PUBLISHED);
                return;
            }
            if (System.nanoTime() - start >= budget) {
                throw new AssertionError("Original qualified Stage did not publish before the fixture deadline");
            }
            Thread.sleep(50);
        }
    }

    /** Replay must retain the complete original child, version and referenced FILE roster. */
    static void requireReplay(EmbeddedCoordinator recovered, TrustedExactStageRelease role,
            AuthenticationRequest authentication, StageImportRequest request, StageImportJobStore jobs,
            Reader reader, StageImportManifest frozen, Published first, Duration timeout)
            throws InterruptedException, IOException {
        assertThat(request.importId()).isEqualTo(frozen.importId());
        submitAndAwait(recovered, role, authentication, request, jobs, frozen.tenantId(), frozen.principal(), timeout);
        assertThat(observePublished(reader, frozen.importId(), frozen.tenantId(), frozen.principal())).isEqualTo(first);
    }

    public record ReadRecord(UUID event, String execution, String task, String worker, String coordinator,
            String incarnation, long fence, String state) {}

    /** A single authorized observation of the immutable published claim and original receipts. */
    public record Observation(StageImportJobStore.Job job, StageImportStore.State state,
            StageImportStore.FrozenExactIntent intent, StageImportStore.FrozenNativeClaim claim,
            StageImportStore.FrozenReadObservation.Joined read, String observedProjectionSha256,
            ReadRecord scheduled, ReadRecord finished,
            List<StageImportStore.SnapshotPublication> accepted, StageImportStore.SnapshotPublication committed,
            List<org.pangrova.query.api.journal.QueryStateEvent> admissions,
            List<org.pangrova.file.api.importing.FrozenStageFile> roster) {
        public Observation {
            accepted = List.copyOf(accepted);
            admissions = List.copyOf(admissions);
            roster = List.copyOf(roster);
        }
    }

    @FunctionalInterface
    public interface Reader {
        Observation original(UUID importId, String tenant, String principal) throws IOException;
    }

    public static Published observePublished(Reader reader, UUID importId, String tenant, String principal)
            throws IOException {
        var row = reader.original(importId, tenant, principal);
        var job = row.job();
        var original = job.manifest().orElseThrow();
        var claim = row.claim();
        var intent = row.intent().write();
        var child = StageImportRows.childExecutionId(importId);
        assertThat(original.importId()).isEqualTo(importId);
        assertThat(original.tenantId()).isEqualTo(tenant);
        assertThat(original.principal()).isEqualTo(principal);
        assertThat(original.publicationMode()).isEqualTo(org.pangrova.common.enums.StagePublicationMode.EXACT_VERSIONED);
        assertThat(job.terminal()).contains(StageImportTerminal.PUBLISHED);
        assertThat(row.state().manifest()).isEqualTo(original);
        assertThat(row.state().writeBinding()).contains(intent);
        assertThat(row.state().published()).contains(row.committed());
        assertThat(row.accepted()).containsExactly(row.committed());
        assertThat(row.committed().tableId()).isEqualTo(intent.destinationTableId());
        assertThat(row.committed().manifestSha256()).isEqualTo(original.sha256());
        assertThat(row.committed().snapshotVersion()).isEqualTo(Math.addExact(intent.baseVersion(), 1));
        assertThat(intent.childExecutionId()).isEqualTo(child);
        assertThat(claim.childExecutionId()).isEqualTo(child);
        assertThat(claim.rowManifestSha256()).isEqualTo(intent.rowManifestSha256());
        assertThat(claim.physicalProjectionSha256()).isEqualTo(row.observedProjectionSha256());
        assertThat(claim.readIssuanceId())
                .isEqualTo(FrozenReadIdentity.issue(importId, original.sha256(), claim.rowManifestSha256()));
        var scheduled = row.scheduled();
        assertThat(scheduled.event()).isEqualTo(claim.readIssuanceId());
        assertThat(scheduled.execution()).isEqualTo(original.executionId());
        assertThat(scheduled.task()).isEqualTo(FrozenReadIdentity.task(claim.readIssuanceId()));
        assertThat(scheduled.worker()).isEqualTo(claim.workerId());
        assertThat(scheduled.state()).isEqualTo("SCHEDULED");
        assertThat(row.finished()).isEqualTo(new ReadRecord(FrozenReadIdentity.result(claim.readIssuanceId()),
                scheduled.execution(), scheduled.task(), scheduled.worker(), scheduled.coordinator(),
                scheduled.incarnation(), scheduled.fence(), "FINISHED"));
        assertThat(row.read().issued()).isEqualTo(claim.readIssuanceId());
        assertThat(row.read().rowManifestSha256()).isEqualTo(claim.rowManifestSha256());
        assertThat(row.read().workerId()).isEqualTo(claim.workerId());
        assertThat(row.read().bytes()).isEqualTo(original.sources().stream()
                .mapToLong(StageImportManifest.Source::sizeBytes).reduce(0L, Math::addExact));
        assertThat(row.admissions()).singleElement().satisfies(event -> {
            assertThat(event.queryId()).isEqualTo(child);
            assertThat(event.state()).isEqualTo("QUEUED");
            assertThat(event.acceptance().principal()).isEqualTo(principal);
            assertThat(event.acceptance().idempotencyKeyDigest()).isEqualTo(StageImportRows.idempotencyKeyDigest(importId));
            assertThat(Sha256Digests.sha256Hex(event.sql())).isEqualTo(intent.sqlSha256());
        });
        var roots = new ArrayList<RetainedSource>();
        var locators = row.intent().rows().locators();
        assertThat(locators).hasSize(intent.expectedRows());
        assertThat(row.roster()).hasSize(original.sources().size()).hasSize(intent.expectedRows());
        for (int i = 0; i < row.roster().size(); i++) {
            var file = row.roster().get(i);
            var selected = file.revision();
            var reference = selected.revision();
            var source = original.sources().get(i);
            assertThat(file.importId()).isEqualTo(importId);
            assertThat(file.childExecutionId()).isEqualTo(child);
            assertThat(file.rowManifestSha256()).isEqualTo(intent.rowManifestSha256());
            assertThat(file.manifestSha256()).isEqualTo(original.sha256());
            assertThat(file.sourceSha256()).isEqualTo(source.sha256()).isEqualTo(locators.get(i).sourceSha256());
            assertThat(reference.scopeSha256()).isEqualTo(original.backendSha256());
            assertThat(reference.sizeBytes()).isEqualTo(source.sizeBytes());
            String locator = Sha256Digests.sha256Hex(locators.get(i).uri());
            assertThat(Sha256Digests.sha256Hex(file.locator().uri())).isEqualTo(locator);
            roots.add(new RetainedSource(source.sha256(), reference.provider().name(), reference.scopeSha256(),
                    reference.objectKey(), reference.versionId(), selected.object().checksum(),
                    reference.sizeBytes(), locator));
        }
        roots.sort(java.util.Comparator.comparing(RetainedSource::sourceSha256));
        return new Published(child, row.committed().commitFingerprint(), row.committed().snapshotVersion(),
                row.committed().snapshotManifestSha256(), original.sha256(), claim, List.copyOf(roots));
    }
}
