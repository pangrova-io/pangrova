package org.pangrova.testing.integration.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Recorded;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Slot;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual old coordinator yields only after the real final manifest provider ACK is durably retained. */
final class OrdinaryPublicationRecoveryQualification implements AutoCloseable {
    private final IndexQualificationAuthority host;
    private final OrdinaryPublicationStorage physical;
    private IndexQualificationAuthority successor;
    private ManagedSourceCatalog reopened;

    LanceOrdinaryFileOwnerIntegrationTest.Original reopened(LanceOrdinaryFileOwnerIntegrationTest.Original original) {
        return new LanceOrdinaryFileOwnerIntegrationTest.Original(original.descriptor(), original.output(),
                java.util.Objects.requireNonNull(reopened), original.task(), original.location(), original.exchange(),
                original.worker(), original.actor());
    }
    private final AtomicReference<ExecutionAnchor> yielded = new AtomicReference<>();

    OrdinaryPublicationRecoveryQualification(IndexQualificationAuthority host, OrdinaryPublicationStorage physical) {
        this.host = host;
        this.physical = physical;
    }

    void transfer(CatalogDescriptor catalog, LanceOrdinaryFinalObjects.Session original,
            LanceOrdinaryFinalObjects.Candidate candidate) throws IOException {
        String manifest = original.original().publication().reservation().manifestRelativePath();
        var anchors = host.anchors();
        var owner = anchors.current(original.original().issuance().executionId()).orElseThrow();
        // A test-only stop at the true synchronous ACK boundary. The provider submits normally,
        // and the original durable ACK is committed before the normal owner yields its lease.
        physical.transfer(catalog, new LanceOrdinaryFinalObjects.Session() {
            @Override public LanceOrdinaryPublicationInvocation original() { return original.original(); }
            @Override public org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment() {
                return original.deployment();
            }
            @Override public void requireCurrent() { original.requireCurrent(); }
            @Override public List<Recorded> reserve() { return original.reserve(); }
            @Override public void start(Slot slot) { original.start(slot); }
            @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
                boolean finalManifest = slot.output().relativePath().equals(manifest);
                original.acknowledge(slot, revision);
                if (finalManifest) {
                    assertThat(original.acknowledged(slot)).isEqualTo(revision);
                    assertThat(yielded.compareAndSet(null, owner)).isTrue();
                    assertThat(anchors.yield(owner)).isTrue();
                    throw new IllegalStateException("Original Coordinator stopped before replying to ACK");
                }
            }
            @Override public ExactObjectRevision acknowledged(Slot slot) { return original.acknowledged(slot); }
            @Override public ExactReceipt confirm(Slot slot, ExactObjectRevision revision, String digest) {
                return original.confirm(slot, revision, digest);
            }
            @Override public List<ExactReceipt> verified() { return original.verified(); }
            @Override public PreparedSourcePublication seal() { return original.seal(); }
        }, candidate);
    }

    boolean interrupted() { return yielded.get() != null; }

    @Override
    public void close() throws Exception {
        if (successor != null) successor.close();
    }

    record Recovered(ManagedSourceCatalog catalog, PreparedSourcePublication prepared) {}

    /** Genuine replacement execution owner, original exact two versions, no new provider submission. */
    Recovered recover(LanceOrdinaryFileOwnerIntegrationTest.Original original,
            SourcePublicationReservation reservation, OrdinaryInitialCandidate actualCandidate,
            OssVersionedObjectFixture wire) throws Exception {
        var previous = java.util.Objects.requireNonNull(yielded.get());
        if (successor != null) throw new IllegalStateException("Coordinator already replaced");
        successor = host.successor(previous);
        var anchor = successor.acquire(reservation.executionId(), Duration.ofMinutes(5));
        assertThat(anchor.ownerId().equals(previous.ownerId())
                && anchor.ownerIncarnation().equals(previous.ownerIncarnation())).isFalse();
        assertThat(anchor.fencingToken()).isGreaterThan(previous.fencingToken());
        var catalog = successor.select(anchor);
        assertThat(catalog.deployment()).isEqualTo(original.catalog().deployment());
        var files = (LanceOrdinaryFileAuthority) catalog;
        assertThat(files.preparedOrdinaryPublication(reservation)).isEmpty();
        var decision = files.recoverOrdinaryFinalObjects(reservation);
        assertThat(decision.originalInvocation()).isTrue();
        var session = decision.recoverable().orElseThrow();
        var plan = session.plan();
        assertThat(plan.objects()).extracting(Recorded::state).containsExactly(
                CatalogWriteObjectState.VERIFIED, CatalogWriteObjectState.ACKNOWLEDGED);
        plan.requireCandidate(LanceOrdinaryFinalObjects.Candidate.from(actualCandidate));
        wire.clearRequests();
        var sealed = physical.recover(original.descriptor(), session);
        assertThat(sealed.candidate().manifestSha256()).containsExactly(actualCandidate.getManifestSha256().toByteArray());
        assertThat(wire.requests()).noneMatch(request -> request.method().equals("PUT"));
        for (var object : plan.objects()) {
            var revision = object.revision().orElseThrow();
            String path = "/bucket/" + revision.objectKey();
            assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                    && request.path().equals(path) && request.query().equals("versionId=" + revision.versionId()));
        }
        reopened = catalog;
        return new Recovered(catalog, sealed);
    }
}
