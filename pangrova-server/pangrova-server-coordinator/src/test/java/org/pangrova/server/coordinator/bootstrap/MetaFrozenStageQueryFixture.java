package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;

/** Verifies the original Stage child key using the same Meta publisher and historical owner as query admission. */
public final class MetaFrozenStageQueryFixture {
    private MetaFrozenStageQueryFixture() {}

    public static void acceptAndReopen(MetaFileFixture fixture, ObjectLocation location,
            ObjectStoreAccessorProvider provider, String tenant, QueryAcceptanceRequest original,
            ExecutionAnchor child, Runnable requireStarted) {
        var journal = new MetaQueryJournalPublisher(fixture.runtime(), location, provider);
        var subject = new SourceIssuerIntentCodec.Owner(tenant, original.principal());
        var scoped = MetaQueryJournalPublisher.stageRequest(subject, original);
        requireStarted.run();
        if (journal.retainedOrdinary(subject, scoped).isPresent()) throw new AssertionError("Unexpected prior child");
        journal.publishOrdinary(subject, original.requestFingerprint(), scoped, child,
                QueryAcceptance.DEFAULT_RETENTION_MS, requireStarted);
        var reopened = new MetaQueryJournalPublisher(fixture.runtime(), location, provider);
        var retained = reopened.retainedOrdinary(subject, scoped).orElseThrow();
        if (!retained.receipt().queryId().equals(child.executionId())
                || reopened.stageChild(tenant, child.executionId(), original).isEmpty()) {
            throw new AssertionError("Missing original admitted Stage child after reopen");
        }
    }
}
