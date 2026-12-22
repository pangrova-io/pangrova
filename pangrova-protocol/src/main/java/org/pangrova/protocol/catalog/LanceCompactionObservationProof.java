package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.Observation;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.ObservedIndex;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.PhysicalReads;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure.Observed;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Small evidence for reopening the original joined observer without persisting the object roster twice. */
@Internal
public record LanceCompactionObservationProof(String retainedBitmap, PhysicalReads reads, String responseSha256) {
    public static final int MAX_BYTES = 512;
    private static final int BITMAP_BYTES = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS / Byte.SIZE;
    private static final HexFormat HEX = HexFormat.of();

    public LanceCompactionObservationProof {
        if (retainedBitmap == null || retainedBitmap.length() != BITMAP_BYTES * 2) {
            throw new IllegalArgumentException("Lance observer proof must use its original bounded retained bitmap");
        }
        var mask = HEX.parseHex(retainedBitmap);
        if (!HEX.formatHex(mask).equals(retainedBitmap)) {
            throw new IllegalArgumentException("Lance observer proof must use canonical retained bitmap bytes");
        }
        Objects.requireNonNull(reads);
        Sha256Digests.requireSha256(responseSha256, "original Lance observer result");
    }

    /** Bounded canonical control metadata. No object paths or provider credentials are serialized. */
    public CompactionStageFrames.Frame encode() throws IOException {
        return CompactionStageFrames.encode(this, MAX_BYTES);
    }

    /** Decode a witness only. Its digest and original authority still have to be checked separately. */
    public static LanceCompactionObservationProof decode(InputStream input) throws IOException {
        return Objects.requireNonNull(CompactionStageFrames.read(input, MAX_BYTES,
                LanceCompactionObservationProof.class), "Missing joined Lance observer evidence");
    }

    /**
     * Freeze the real authenticated observation against the caller's already reopened original ordered inventory.
     * The original reply remains authoritative; this witness is not invocation, Worker or publication permission.
     */
    public static LanceCompactionObservationProof freeze(LanceCompactionFinalJoin reply,
            SourcePrepareInvocation issuance, LanceCompactionFinalWorkerLease lease,
            LanceCompactionAuthority.FinalIdentity identity, String authenticatedWorker,
            WorkerExecutionIdentity authenticatedProcess, List<Required> original) {
        LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, issuance);
        byte[] response = reply.verifyOriginal(issuance, lease, identity, authenticatedWorker, authenticatedProcess);
        return freezeVerified(reply, original, response);
    }

    /** Record the original independent indexed observation without copying output receipts into the witness. */
    public static LanceCompactionObservationProof freezeIndexed(LanceCompactionFinalJoin reply,
            LanceFinalizationPlanContext.Expected expected, LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.FinalPublication publication, String authenticatedWorker,
            WorkerExecutionIdentity authenticatedProcess, List<Required> original) {
        LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, expected.role().invocation());
        var response = LanceIndexedCompactionProof.verifyObserverDigest(
                reply, expected, source, publication, authenticatedWorker,
                authenticatedProcess);
        return freezeVerified(reply, original, response);
    }

    private static LanceCompactionObservationProof freezeVerified(LanceCompactionFinalJoin reply,
            List<Required> original, byte[] response) {
        if (!(reply.outcome() instanceof Observation actual)) {
            throw new IllegalArgumentException("Expected an independently joined Lance observer");
        }
        requireOrderedOriginal(original);
        byte[] mask = new byte[BITMAP_BYTES];
        int index = 0;
        for (var retained : actual.observed().retained()) {
            while (index < original.size()
                    && Utf8Order.compareUnsigned(original.get(index).uri(), retained.uri()) < 0) {
                index++;
            }
            if (index == original.size() || !original.get(index).equals(retained)) {
                throw new IllegalArgumentException(
                        "Lance observer membership differs from original versioned receipts");
            }
            mask[index / Byte.SIZE] |= (byte) (1 << (index % Byte.SIZE));
            index++;
        }
        return new LanceCompactionObservationProof(HEX.formatHex(mask), reply.reads(), HEX.formatHex(response));
    }

    /** Reconstructs the same reply only when the original catalog truth and all settled receipts match its digest. */
    public LanceCompactionFinalJoin reopen(SourcePrepareInvocation issuance, LanceCompactionFinalWorkerLease lease,
            LanceCompactionAuthority.FinalIdentity identity, List<Required> original, ObservationFacts facts) {
        var reply = rebuild(issuance, lease, original, facts, null);
        var target = lease.target();
        requireResponse(reply.verifyOriginal(issuance, lease, identity, target.workerId(), target.identity()));
        return reply;
    }

    /** Rebuild indexed observation from the original slot ledger and the original compact witness only. */
    public LanceCompactionFinalJoin reopenIndexed(LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalPublication publication,
            List<Required> original, ObservationFacts facts) {
        var lease = expected.role().assignment();
        var receipts = List.copyOf(publication.objects().verifiedOutputs());
        var proven = publication.reopenVerifiedIndexedMetadata(source, receipts);
        var ordered = receipts.stream()
                .sorted((left, right) -> Utf8Order.compareUnsigned(left.uri(), right.uri())).toList();
        var index = new ObservedIndex(proven.successor(), proven.fieldId(), ordered);
        var reply = rebuild(expected.role().invocation(), lease, original, facts, index);
        var target = lease.target();
        requireResponse(LanceIndexedCompactionProof.verifyObserverDigest(reply, expected, source, publication,
                target.workerId(), target.identity()));
        return reply;
    }

    private LanceCompactionFinalJoin rebuild(SourcePrepareInvocation issuance, LanceCompactionFinalWorkerLease lease,
            List<Required> original, ObservationFacts facts, ObservedIndex indexProof) {
        if (lease.role() != LanceFinalizationRole.OBSERVER) {
            throw new IllegalArgumentException("A Lance finalization proof reopens only its original observer");
        }
        LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, issuance);
        requireOrderedOriginal(original);
        var retained = new ArrayList<Required>();
        byte[] mask = HEX.parseHex(retainedBitmap);
        for (int index = 0; index < SourceExactClosureAuthority.MAX_SELECTED_MEMBERS; index++) {
            if ((mask[index / Byte.SIZE] & (1 << (index % Byte.SIZE))) == 0) {
                continue;
            }
            if (index >= original.size()) {
                throw new IllegalArgumentException("Lance observer retained bit has no original data receipt");
            }
            retained.add(original.get(index));
        }
        var observed = new Observed(facts.version(), facts.rows(), facts.settledGroups(), facts.parentManifestSha256(),
                facts.schemaSha256(), facts.manifestSha256(), facts.transactionSha256(), retained, facts.generated());
        var target = lease.target();
        return new LanceCompactionFinalJoin(issuance.invocationId(), HEX.formatHex(issuance.requestSha256()),
                target, reads, new Observation(observed, indexProof));
    }

    private void requireResponse(byte[] originalResponse) {
        if (!MessageDigest.isEqual(originalResponse, HEX.parseHex(responseSha256))) {
            throw new IllegalArgumentException(
                    "Recovered Lance observation differs from its originally joined response");
        }
    }

    /** Facts supplied by the existing exact catalog/settlement authority, never by a recovery request. */
    public record ObservationFacts(long version, long rows, int settledGroups, String parentManifestSha256,
            String schemaSha256, String manifestSha256, String transactionSha256, List<Required> generated) {
        public ObservationFacts { generated = List.copyOf(generated); }
    }

    private static void requireOrderedOriginal(List<Required> original) {
        if (original.isEmpty() || original.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Missing complete original Lance data receipts");
        }
        String prior = "";
        for (var receipt : original) {
            if (receipt.expectedBytes() <= 0 || Utf8Order.compareUnsigned(prior, receipt.uri()) >= 0) {
                throw new IllegalArgumentException("Lance source receipts must keep their original strict order");
            }
            prior = receipt.uri();
        }
    }
}
