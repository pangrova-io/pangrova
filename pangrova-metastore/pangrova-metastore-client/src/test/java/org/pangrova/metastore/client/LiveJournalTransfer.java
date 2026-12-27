package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Committed;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Entered;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedTransfer;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EncodedJournalIntent;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderEvent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPhase;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercise both original event types with separate Coordinator and provider mTLS channels. */
record LiveJournalTransfer(QueryJournalAuthorityClient coordinator, QueryJournalAuthorityClient provider,
        LocalJournalObjects objects) {
    record Published(ObjectRef reference, long revision) {}

    Published publish(ProviderEvent event, long previous, Instant deadline, MetaCallDeadline workflow)
            throws IOException {
        var target = objects.target(event);
        var reserve = event.reserve(target, deadline);
        var selector = reserve.selector();
        boolean terminal = event.terminal();
        var proof = provider.currentProviderActor(deadline, workflow);
        var actor = provider.requireProviderActor(proof, workflow);
        long reserved = committed("reserve", coordinator.mutate(reserve, workflow), previous);
        var original = read(event, reserve, reserved, deadline, workflow);
        assertEquals(QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_RESERVED, original.observation().getPhase());
        assertTrue(original.acknowledged().isEmpty());

        var startDeadline = MetaWireCodec.decodeInstant(original.observation().getObservationExpiresAt());
        var start = QueryJournalIntentCodec.start(selector, actor, terminal, startDeadline);
        var result = provider.mutate(start, workflow);
        var entered = assertInstanceOf(Entered.class, result, () -> "START " + result);
        long started = entered.receipt().getAppliedRevision();
        assertTrue(Long.compareUnsigned(started, reserved) > 0);
        var startSha = entered.claimStart(selector, proof, original, terminal, startDeadline, workflow);
        assertThrows(IllegalStateException.class,
                () -> entered.claimStart(selector, proof, original, terminal, startDeadline, workflow));
        provider.requireProviderActor(proof, workflow);
        assertTrue(original.remainingNanos(workflow) > 0);
        var physical = objects.putOriginal(original.exactTarget(), event.canonicalBytes());

        // The immutable version has already been written. Only custody ACK has its own deadline.
        var timeout = Duration.ofSeconds(5);
        var custodyDeadline = MetaCallDeadline.absoluteAfter(timeout);
        var ack = QueryJournalIntentCodec.acknowledge(selector, actor, startSha, target, physical,
                terminal, custodyDeadline);
        long acknowledged = committed("ACK", provider.mutate(ack,
                MetaCallDeadline.start(custodyDeadline, timeout)), started);

        var selected = read(event, reserve, acknowledged, startDeadline, workflow);
        var observation = selected.observation();
        assertEquals(digest(startSha), observation.getOriginalStartSha256());
        assertEquals(digest(actor.certificateSha256()), observation.getOriginalStartCertificateSha256());
        assertEquals(actor.enrollmentRevision(), observation.getOriginalStartEnrollmentRevision());
        assertEquals(startDeadline, MetaWireCodec.decodeInstant(observation.getOriginalStartDeadline()));
        var reference = selected.acknowledged().orElseThrow();
        assertEquals(physical, reference);
        var expiry = MetaWireCodec.decodeInstant(observation.getObservationExpiresAt());
        workflow.limit(expiry);
        provider.requireProviderActor(proof, workflow);
        selected.requirePhysicalVerification(workflow);
        objects.requireOriginal(event, reference);
        selected.requirePhysicalVerification(workflow);
        var verify = QueryJournalIntentCodec.verify(selector, actor, startSha, target, reference,
                selector.draftSha256(), terminal, expiry);
        long verified = committed("VERIFY", provider.mutate(verify, workflow), acknowledged);
        var commit = QueryJournalIntentCodec.commit(selector, event.owner(), terminal, expiry);
        return new Published(reference, committed("COMMIT", coordinator.mutate(commit, workflow), verified));
    }

    private VerifiedTransfer read(ProviderEvent event, EncodedJournalIntent reserve, long revision,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var read = provider.readTransfer(reserve.selector(), event.terminal(),
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER, deadline, workflow);
        var selected = assertInstanceOf(VerifiedTransfer.class, read, () -> "transfer " + read);
        selected.requireLive(workflow);
        var observation = selected.observation();
        assertEquals(revision, observation.getPrimaryRevision());
        assertEquals(reserve.canonicalOriginalBody(), observation.getCanonicalOriginalReserveBody());
        assertEquals(digest(event.acceptanceSha256()), observation.getOriginalEventAcceptanceSha256());
        assertEquals(objects.target(event), selected.exactTarget());
        objects.requirePolicy(observation.getProviderPolicy());
        return selected;
    }

    private static long committed(String action, QueryJournalAuthorityClient.MutationResult result, long previous) {
        var committed = assertInstanceOf(Committed.class, result, () -> action + " " + result);
        long revision = committed.receipt().getAppliedRevision();
        assertTrue(Long.compareUnsigned(revision, previous) > 0, action);
        return revision;
    }

    private static ByteString digest(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
