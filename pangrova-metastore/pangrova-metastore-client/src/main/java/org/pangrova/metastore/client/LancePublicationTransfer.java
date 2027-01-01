package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Candidate;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Recorded;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Slot;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** The transfer session never owns publication. Every external effect requires a new Meta START. */
final class LancePublicationTransfer implements LanceOrdinaryFinalObjects.Session {
    private static final int ISSUE = 1;
    private static final int RESERVE = 2;
    private static final int START = 3;
    private static final int ACK = 4;
    private static final int VERIFY = 5;
    private static final int SEAL = 6;
    private static final int COMMIT = 7;

    private final LanceOrdinarySlotClient client;
    private final WriteQualityRules.Permit permit;
    private final LanceOrdinaryPublicationInvocation original;
    private final SourceCatalogDeployment deployment;
    private final Instant deadline;
    private final MetaCallDeadline workflow;
    private final byte[] encoded;
    private boolean sealed;
    private final List<Slot> slots;
    private final ExactObjectRevision[] acknowledged = new ExactObjectRevision[2];
    private final ExactReceipt[] verified = new ExactReceipt[2];

    LancePublicationTransfer(LanceOrdinarySlotClient client, WriteQualityRules.Permit permit,
            LanceOrdinaryPublicationInvocation original, Candidate candidate, List<String> winners,
            String workerId, WorkerExecutionIdentity worker, SourceCatalogDeployment deployment,
            Instant deadline, MetaCallDeadline workflow, String nextPayloadSha256) {
        this.client = client;
        this.permit = permit;
        this.original = original;
        this.deployment = deployment;
        this.deadline = deadline;
        this.workflow = workflow;
        var gate = permit.original();
        var reservation = original.publication().reservation();
        var base = reservation.base();
        var scope = gate.scope();
        if (!gate.commitFingerprint().equals(reservation.fingerprint())
                || !gate.owner().anchor().executionId().equals(reservation.executionId())
                || gate.expectedHeadRevision() != base.revision() || !scope.tenant().equals(base.key().tenant())
                || !scope.catalog().equals(deployment.catalog()) || !scope.schema().equals(base.key().table().schema())
                || !scope.table().equals(base.key().table().table()) || gate.catalogRevision() != deployment.revision()
                || !scope.catalogIncarnation().equals(deployment.incarnation())
                || winners.size() != original.publication().winners().size()) {
            throw new SecurityException("Lance publication differs from its accepted query");
        }
        slots = candidate == null ? List.of() : candidate.outputs(original.publication()).stream()
                .map(this::slot).toList();
        var roster = List.copyOf(winners);
        encoded = encode(out -> write(out, candidate, roster, workerId, worker, nextPayloadSha256));
    }

    private Slot slot(Output output) {
        var reservation = original.publication().reservation();
        var dataset = reservation.base().datasetUri();
        var target = new ExactObjectRevision.Target(StorageObjectScope.requireRemoteProvider(dataset),
                reservation.exactRevisionScopeSha256(),
                URI.create(dataset + "/" + output.relativePath()).getRawPath().substring(1), output.bytes());
        var id = UUID.nameUUIDFromBytes(encode(out -> {
            out.write(original.issuance().requestSha256());
            text(out, output.relativePath(), 1024);
            out.write(digestBytes(output.sha256()));
        }));
        return new Slot(id, output, target);
    }

    private void write(DataOutputStream out, Candidate candidate, List<String> winners,
            String workerId, WorkerExecutionIdentity worker, String nextPayloadSha256) throws IOException {
        var gate = permit.original();
        QualityRuleIntentCodec.writeScope(out, gate.owner(), gate.acceptanceSha256(), gate.scope());
        out.writeLong(gate.catalogRevision());
        out.writeLong(gate.expectedHeadRevision());
        out.write(digestBytes(gate.commitFingerprint()));
        out.writeLong(permit.ruleRevision());
        out.writeBoolean(permit.proof().isPresent());
        if (permit.proof().isPresent()) {
            var proof = permit.proof().orElseThrow();
            out.write(digestBytes(proof.eventSha256()));
            out.writeLong(proof.appliedRevision());
            out.write(digestBytes(proof.contentSha256()));
            out.write(digestBytes(proof.sourceSha256()));
        }
        var issuance = original.issuance();
        out.write(HexFormat.of().parseHex(issuance.invocationId()));
        out.write(issuance.requestSha256());
        text(out, workerId, 1024);
        text(out, issuance.workerEndpoint(), 1024);
        text(out, worker.admissionDomainId(), 1024);
        text(out, worker.incarnationId(), 1024);
        var publication = original.publication();
        out.writeLong(publication.timestampMs());
        out.writeLong(publication.reservation().base().version());
        out.writeLong(publication.rows());
        out.write(digestBytes(nextPayloadSha256));
        var stage = original.frozenStage();
        var observed = candidate == null ? com.google.protobuf.ByteString.EMPTY : candidate.observedStageProjection();
        if (stage.isEmpty() && !observed.isEmpty() || stage.isPresent() && candidate != null
                && !stage.orElseThrow().projection().getPhysicalProjectionSha256().equals(observed)) {
            throw new SecurityException("Lance Native result does not match the original Stage projection");
        }
        out.writeShort(winners.size() | (stage.isPresent() ? 0x8000 : 0));
        for (int i = 0; i < winners.size(); i++) {
            var winner = publication.winners().get(i);
            out.write(digestBytes(winners.get(i)));
            out.writeLong(winner.rows());
            out.write(digestBytes(winner.transaction().sha256()));
        }
        if (stage.isPresent()) {
            stage.orElseThrow().projection().getPhysicalProjectionSha256().writeTo(out);
            if (candidate == null) out.write(new byte[32]);
            else observed.writeTo(out);
        }
        if (candidate == null) {
            out.write(new byte[3 * 32 + 2 * Long.BYTES]);
        } else {
            out.write(candidate.joinedSha256());
            for (var slot : slots) {
                out.writeLong(slot.output().bytes());
                out.write(digestBytes(slot.output().sha256()));
            }
        }
    }

    private void send(int step, int index, ExactObjectRevision revision, Consumer<EncodedIntent> beforeCommit) {
        var owner = permit.original().owner();
        var anchor = owner.anchor();
        var actor = new SourceCoordinatorActor(digestBytes(owner.coordinatorCertificate()),
                owner.enrollmentRevision(), anchor.ownerId(), anchor.ownerIncarnation());
        var body = encode(out -> {
            actor.write(out);
            out.write(digestBytes(permit.original().commitFingerprint()));
            out.writeInt(index);
            out.write(Sha256Digests.sha256().digest(encoded));
            out.writeByte(5);
            out.write(encoded);
            out.writeByte(step);
            if (step == COMMIT) {
                for (var receipt : verified()) {
                    ImmutableRootRefCodec.writeObject(out, new ObjectRef(receipt.revision(), receipt.sha256()));
                }
            } else if (revision != null) {
                ImmutableRootRefCodec.writeObject(out, new ObjectRef(revision, slots.get(index).output().sha256()));
            }
        });
        client.submit(body, deadline, workflow, step == ISSUE || step == START, beforeCommit);
    }

    void issue() { send(ISSUE, 0, null, null); }

    CommittedWrite publish(LanceOrdinarySlotClient owner, Consumer<EncodedIntent> beforeCommit) {
        if (client != owner || !sealed) throw new SecurityException("Expected the original sealed Lance pair");
        send(COMMIT, 0, null, java.util.Objects.requireNonNull(beforeCommit));
        long appended = Math.subtractExact(original.publication().rows(), original.publication().reservation()
                .base().rows());
        return new CommittedWrite(appended, appended);
    }

    @Override public LanceOrdinaryPublicationInvocation original() { return original; }
    @Override public SourceCatalogDeployment deployment() { return deployment; }
    @Override public void requireCurrent() {
        workflow.limit(deadline);
        workflow.requireLive();
    }

    @Override public List<Recorded> reserve() {
        send(RESERVE, 0, null, null);
        return slots.stream().map(s -> new Recorded(s, CatalogWriteObjectState.RESERVED, Optional.empty())).toList();
    }

    private int index(Slot slot) {
        int index = slots.indexOf(slot);
        if (index < 0) throw new SecurityException("Foreign Lance final output");
        return index;
    }

    @Override public void start(Slot slot) {
        send(START, index(slot), null, null);
    }

    @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
        int index = index(slot);
        if (!slot.target().acknowledged(revision.versionId()).equals(revision)) {
            throw new SecurityException("Different Lance output acknowledgement");
        }
        send(ACK, index, revision, null);
        acknowledged[index] = revision;
    }

    @Override public ExactObjectRevision acknowledged(Slot slot) {
        return Optional.ofNullable(acknowledged[index(slot)]).orElseThrow();
    }

    @Override public ExactReceipt confirm(Slot slot, ExactObjectRevision revision, String digest) {
        if (!acknowledged(slot).equals(revision) || !slot.output().sha256().equals(digest)) {
            throw new SecurityException("Lance metadata verification differs from the original acknowledgement");
        }
        int index = index(slot);
        send(VERIFY, index, revision, null);
        var dataset = original.publication().reservation().base().datasetUri();
        verified[index] = new ExactReceipt(dataset + "/" + slot.output().relativePath(), revision, digest);
        return verified[index];
    }

    @Override public List<ExactReceipt> verified() {
        return List.of(verified[0], verified[1]);
    }

    @Override public PreparedSourcePublication seal() {
        var metadata = verified();
        var manifest = metadata.get(1);
        var publication = original.publication();
        var reservation = publication.reservation();
        var base = reservation.base();
        var data = publication.winners().stream().flatMap(value -> value.data().stream())
                .sorted(Comparator.comparing(ExactReceipt::uri)).toList();
        var selected = data.stream().map(value -> new CatalogObjectMembership.Required(value.uri(),
                value.revision().sizeBytes())).toList();
        var scope = new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(), base.datasetUri());
        CatalogObjectMembership.verifyExact(scope, selected.iterator(), data.iterator());
        var objects = java.util.stream.Stream.concat(data.stream(), metadata.stream())
                .map(value -> new SourceObjectPage.ObjectReference(
                        value.uri().substring(base.datasetUri().length() + 1), value.revision().sizeBytes(),
                        SourceObjectPurpose.SOURCE)).sorted(Comparator.comparing(
                                SourceObjectPage.ObjectReference::relativePath)).toList();
        var page = new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
        var reference = new AcceptedSourceSnapshot(deployment, base.key().tenant(), base.tableId(),
                base.generation(), base.datasetUri(), Math.addExact(base.version(), 1),
                reservation.manifestRelativePath(), digestBytes(manifest.sha256()), base.schemaSha256(),
                manifest.revision().sizeBytes(), "V2", reservation.fingerprint(), deployment.revision(),
                reservation.exactRevisionScopeSha256());
        var prepared = new PreparedSourcePublication(reference, publication.rows(), objects.size(),
                page.sha256(), publication.inheritedMembership());
        send(SEAL, 0, null, null);
        sealed = true;
        return prepared;
    }
}
