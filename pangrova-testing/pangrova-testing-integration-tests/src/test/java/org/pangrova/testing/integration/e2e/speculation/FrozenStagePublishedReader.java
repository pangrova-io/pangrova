package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StageImportState;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.server.coordinator.bootstrap.MetaPublishedStageMember;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions.Published;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions.RetainedSource;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Join an immutable Stage cut, original SQL admission/redo, and the registered capability generation, never HEAD. */
final class FrozenStagePublishedReader {
    private FrozenStagePublishedReader() {}

    static Published read(IndependentLocalProcesses processes, IndependentStageStorage storage, FileCapabilityKeys keys,
            StageImportRequest request) throws Exception {
        var id = request.importId();
        var access = processes.stageAuthority();
        String manifestSha;
        try (var client = processes.coordinatorClientBuilder().build()) {
            var status = client.stageImports().statusFor(request);
            assertThat(status.state()).isEqualTo(StageImportState.PUBLISHED);
            manifestSha = status.manifestSha256();
        }
        var child = StageImportRows.childExecutionId(id);
        // These are straight reads of the original accepted query. They never mint a second child lease.
        var history = processes.history(child);
        var original = OriginalBlobAdmissionEvidence.read(processes, child);
        var committed = original.receipt();
        assertThat(history.state()).isEqualTo("FINISHED");
        assertThat(history.admission().queryId()).isEqualTo(child);
        assertThat(history.admission().explicitKey()).isTrue();
        assertThat(history.admission().keyDigest()).isEqualTo(StageImportRows.idempotencyKeyDigest(id));
        assertThat(committed.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(committed.sourceKind()).isEqualTo(SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT);
        assertThat(committed.executionId()).isEqualTo(child);
        assertThat(committed.table()).isEqualTo(request.destinationTableId());
        var exact = new AtomicReference<MetaPublishedStageMember>();
        Awaitility.await("owned original joined Stage and native projection")
                .atMost(Duration.ofMinutes(2)).until(() -> access.meta().withPublishedStage(access.coordinator(),
                        id, manifestSha, storage.managedLocation(), exact::set));
        var member = exact.get();
        var manifest = member.manifest();
        assertThat(manifest.importId()).isEqualTo(id);
        assertThat(manifest.stageId()).isEqualTo(request.stageId());
        assertThat(manifest.destinationTableId()).isEqualTo(committed.table().toString());
        assertThat(member.fingerprint()).isEqualTo(committed.fingerprint());
        assertThat(member.version()).isEqualTo(Math.addExact(original.base(), 1));
        var scope = new SourceIssuerIntentCodec.Owner(manifest.tenantId(), manifest.principal());
        var locator = member.locators().locators().get(0);
        try (var retained = storage.retainedStageKeys(keys)) {
            var plan = StageImportRows.replayExactPlan(manifest, List.of(member.joined()), member.locators(),
                    retained, member.target());
            assertThat(plan.expectedRows()).isEqualTo(1);
            assertThat(plan.childExecutionId()).isEqualTo(child);
            assertThat(plan.sqlSha256()).isEqualTo(member.sqlSha256());
            assertThat(Sha256Digests.sha256Hex(plan.sql())).isEqualTo(member.sqlSha256());
            assertThat(plan.rowManifestSha256()).isEqualTo(member.claim().rowManifestSha256());
            assertThat(history.admission().requestDigest()).isEqualTo(SourceIssuerIntentCodec.scopedRequestCommitment(
                    scope, new SourceIssuerIntentCodec.Ordinary(), StageImportRows.requestFingerprint(manifest, plan)));
        }
        var winner = member.winnerVersion();
        var observed = new RetainedSource(member.sourceSha256(), winner.provider().name(), winner.scopeSha256(),
                winner.objectKey(), winner.versionId(), member.joined().receipt().object().checksum(),
                winner.sizeBytes(), Sha256Digests.sha256Hex(locator.uri()));
        return new Published(child, committed.fingerprint(), member.version(), member.snapshotSha256(),
                manifest.sha256(), member.claim(), List.of(observed));
    }
}
