package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.metastore.client.CompactionObjectLedger.Phase;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.CompletedObject;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Recorded;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.StageReservations;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.catalog.PaimonStageOutputCommitment;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;
import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
import org.pangrova.protocol.maintenance.CompactionStageCodec;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** One original Worker group. An already opened group cannot start another SDK writer. */
final class MetaPaimonStage extends MetaPaimonSlots implements StageReservations {
    private final Recorded recorded;
    private final MetaPaimonParent parent;
    private final CompactionStage.Attempt attempt;
    private final Optional<PaimonMowCompactionReference> mow;
    private final Optional<PaimonLookupMorCompactionReference> lookup;

    MetaPaimonStage(MetaCompactionObjectSession session, Plan plan, Recorded recorded, MetaPaimonParent parent,
            CompactionStage.Attempt attempt, CoordinatorCompactionDeployment deployment) {
        super(session, plan);
        this.recorded = recorded;
        this.parent = parent;
        this.attempt = attempt;
        mow = PaimonMowCompactionReference.fromOriginalGroup(attempt.group());
        lookup = PaimonLookupMorCompactionReference.fromOriginalGroup(attempt.group());
        var declaration = recorded.admission().declaration();
        if (mow.isPresent() && deployment.paimonMow().stream()
                    .noneMatch(q -> q.matches(declaration, plan.root().tenant()))
                || lookup.isPresent() && deployment.paimonLookupMor().stream()
                    .noneMatch(q -> q.matches(declaration, parent.publication()))) {
            throw new SecurityException("Paimon stage lacks a qualified original deployment");
        }
    }

    @Override public Recorded recorded() { return recorded; }
    @Override public CompactionStage.Attempt attempt() { return attempt; }
    @Override public void requireActive() { session.commit(current(), true); }

    @Override public List<Receipt> originalMembers(long start, int limit) {
        requireActive();
        return parent.page(start, limit);
    }

    @Override public Optional<Receipt> originalMember(String uri) {
        requireActive();
        return parent.member(uri);
    }

    @Override public void beginStage() { startWriter(); }

    @Override public PaimonStagedObject reserve(Plan expected, String uri, long bytes, String sha256) {
        if (lookup.isPresent() || mow.isPresent() && !mow.orElseThrow().ownsDataOutput(expected, uri)) {
            throw new SecurityException("Paimon group does not own this ordinary slot");
        }
        return super.reserve(expected, uri, bytes, sha256);
    }

    @Override public PaimonStagedObject reserveMowIndex(Plan expected, String uri, long bytes, String sha256) {
        if (mow.isEmpty()) throw new SecurityException("Paimon deletion vector requires a MOW group");
        return allocate(expected, uri, bytes, sha256, PaimonStagedObjectKind.MOW_DELETION_VECTOR);
    }

    @Override public PaimonStagedObject reserveLookupOutput(Plan expected, String uri, long bytes, String sha256,
            PaimonLookupOutputRole role) {
        if (lookup.filter(group -> group.ownsOutput(expected, uri, role)).isEmpty()) {
            throw new SecurityException("Paimon LOOKUP output differs from the issued group");
        }
        return allocate(expected, uri, bytes, sha256, role.slot());
    }

    private PaimonStageOutputCommitment commitment(List<CompletedObject> outputs) {
        return PaimonStageOutputCommitment.selected(plan.root().scope(),
                outputs.stream().map(CompletedObject::receipt).toList());
    }

    private String proof(CompactionStage.Receipt receipt, PaimonStageOutputCommitment outputs) {
        if (!attempt.identity().equals(receipt.identity())) throw new SecurityException("Foreign stage receipt");
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "PANGROVA-META-PAIMON-STAGE-V17");
        Sha256Digests.updateUtf8Frame(digest, outputs.membershipSha256());
        digest.update(CompactionStageCodec.encodeReceipt(receipt).toByteArray());
        return HexFormat.of().formatHex(digest.digest());
    }

    @Override public void sealOutputs(CompactionStage.Receipt receipt, PaimonStageOutputCommitment expected) {
        var ledger = session.ledger();
        var actual = commitment(outputs(ledger));
        if (!actual.equals(expected)) throw new SecurityException("Paimon stage omitted or changed an output");
        session.commit(ledger.seal(proof(receipt, actual)), false);
    }

    List<CompletedObject> completed(CompactionStage.Receipt receipt) {
        var ledger = session.ledger();
        var result = outputs(ledger);
        if (ledger.phase() != Phase.SEALED || !proof(receipt, commitment(result)).equals(ledger.proof().orElseThrow())) {
            throw new SecurityException("Paimon output roster differs from the drained stage");
        }
        return result;
    }
}
