package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observation;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observed;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Verified;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Initializes an empty event table using independently admitted preparation and observation. */
@Internal
public final class RealtimeEventPublicationClient {
    private static final int MAX_TEXT = 1024;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-EVENT-CREATE-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-EVENT-STEP-V17\0");
    private final Channel channel;
    private final ReadRoute route;

    RealtimeEventPublicationClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    public RealtimeEventMergeClient merges() {
        return new RealtimeEventMergeClient(this, new RealtimeEventPostingClient(channel, route));
    }

    /** Identity signed by the statement issuer before any Worker dispatch. */
    public record Original(DdlOwner owner, String acceptance, long revision, String schema, String table,
            String release, PrepareRealtimeEventInitializationRequest preparation) {
        public Original {
            var anchor = owner.anchor();
            var lease = preparation.getExecutionOwner();
            if (revision <= 0 || !anchor.executionId().equals(preparation.getExecutionId())
                    || !anchor.ownerId().equals(lease.getOwnerId())
                    || !anchor.ownerIncarnation().equals(lease.getOwnerIncarnation())
                    || anchor.fencingToken() != lease.getFencingToken()) {
                throw invalid("Event initialization belongs to another execution");
            }
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, encode(this::write)));
        }

        private void write(DataOutputStream out) throws IOException {
            var pair = RealtimeEventInitializationEvidence.emptyCreate(preparation);
            var base = preparation.getSource().getAcceptedSnapshot();
            var catalog = preparation.getCatalog();
            var identity = new SourceIdentity(base.getTenantId(), catalog.getCatalogName(), schema, table,
                    base.getTableId(), base.getDatasetUri(), catalog.getCatalogIncarnationId(),
                    base.getTableGeneration(), catalog.getCatalogRevision(),
                    HexFormat.of().formatHex(base.getExactRevisionScopeSha256().toByteArray()));
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(digestBytes(acceptance));
            out.writeLong(revision);
            text(out, preparation.getSecurity().getPrincipal(), MAX_TEXT);
            SourcePublicationIntentCodec.writeSourceIdentity(out, identity);
            base.getPhysicalSchemaSha256().getDigest().writeTo(out);
            writePair(out, base.getMembershipId(), pair);
            out.write(digestBytes(release));
            issuer(out, preparation.getTargetWorkerId(), preparation.getTargetWorker(),
                    Sha256Digests.sha256().digest(preparation.toByteArray()));
        }
    }

    private static byte[] preparation(Original original) {
        return encode(out -> {
            original.write(out);
            out.writeByte(1);
        });
    }

    private static byte[] observing(Original original, Observation value) {
        return encode(out -> {
            original.write(out);
            out.writeByte(2);
            observation(out, original, value);
        });
    }

    /** Proof only. A successful lookup can never authorize another dispatch. */
    public void requireCurrent(RealtimeEventPostingClient.Call call, Original original,
                               java.util.Optional<Observation> stage) {
        var request = original.preparation();
        var base = request.getSource().getAcceptedSnapshot();
        var catalog = request.getCatalog();
        var body = stage.map(value -> observing(original, value)).orElseGet(() -> preparation(original));
        var selection = ReadRealtimeEventPublicationRequest.newBuilder()
                .setPrincipal(request.getSecurity().getPrincipal()).setTenant(base.getTenantId())
                .setCatalog(catalog.getCatalogName()).setSchema(original.schema()).setTable(original.table())
                .setTableId(base.getTableId()).setCatalogRevision(catalog.getCatalogRevision())
                .setCatalogIncarnation(catalog.getCatalogIncarnationId())
                .setOriginalEventStep(ByteString.copyFrom(body)).build();
        new RealtimeEventPostingClient(channel, route).requireCurrentStep(call, selection);
    }

    public void prepare(Original original, Instant deadline, MetaCallDeadline workflow) {
        var operation = mutation(preparation(original), deadline);
        SourceEffectPermit.enter(operation, SourceAuthorityEntered.Kind.EVENT_PUBLICATION, deadline, workflow);
    }

    public void observe(Original original, Observation observation, Instant deadline, MetaCallDeadline workflow) {
        var operation = mutation(observing(original, observation), deadline);
        SourceEffectPermit.enter(operation, SourceAuthorityEntered.Kind.EVENT_PUBLICATION, deadline, workflow);
    }

    public void adopt(Original original, Observation observation, Observed result,
            Instant deadline, MetaCallDeadline workflow) {
        result.requireOriginal(observation);
        var operation = mutation(encode(out -> {
            original.write(out);
            out.writeByte(3);
            observation(out, original, observation);
            text(out, result.eventStoreIncarnation(), MAX_TEXT);
            out.write(result.digest());
        }), deadline);
        if (!operation.mutate(deadline, workflow)) {
            throw new IllegalStateException("Original event initialization remains unconfirmed");
        }
    }

    private static void writeDeclaration(DataOutputStream out, LanceDeclarationClient.Intent declaration,
                                         String release) throws IOException {
        SourceCatalogIntentCodec.writeOwner(out, declaration.owner());
        out.write(digestBytes(declaration.acceptanceSha256()));
        out.writeLong(declaration.authorizationRevision());
        text(out, declaration.actor(), MAX_TEXT);
        SourcePublicationIntentCodec.writeSourceIdentity(out, declaration.source());
        declaration.schema().writeTo(out);
        out.write(digestBytes(release));
    }

    /** A Worker may produce empty metadata only for this exact accepted statement and registered incarnation. */
    public record Genesis(LanceDeclarationClient.Intent declaration, String release,
                          DatasetSchemaFingerprintRequest request) {
        public Genesis {
            org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec.requireRequest(request);
            var anchor = declaration.owner().anchor();
            var source = declaration.source();
            var input = request.getEventGenesis();
            var owner = input.getExecutionOwner();
            if (!request.getSecurity().getTenantId().equals(source.tenant())
                    || !request.getSecurity().getPrincipal().equals(declaration.actor())
                    || !request.getCatalog().getCatalogName().equals(source.catalog())
                    || !request.getCatalog().getCatalogIncarnationId().equals(source.deploymentIncarnation())
                    || request.getCatalog().getCatalogRevision() != source.deploymentRevision()
                    || !input.getSchemaSha256().equals(declaration.schema())
                    || !input.getExecutionId().equals(anchor.executionId())
                    || !owner.getOwnerId().equals(anchor.ownerId())
                    || !owner.getOwnerIncarnation().equals(anchor.ownerIncarnation())
                    || owner.getFencingToken() != anchor.fencingToken()
                    || input.getTimestampMillis() != anchor.acquiredAt().toEpochMilli()
                    || request.getDeadlineEpochMs() > anchor.expiresAt().toEpochMilli()
                    || !input.getIntentSha256().equals(ByteString.copyFrom(digestBytes(membership(declaration))))) {
                throw invalid("Realtime genesis differs from its original CREATE");
            }
        }

        public static String membership(LanceDeclarationClient.Intent declaration) {
            return Sha256Digests.sha256Hex("pangrova.event.empty.v1:" + declaration.statementSha256());
        }

        private byte[] body() {
            return encode(out -> {
                out.writeShort(0);
                out.writeByte(3);
                writeDeclaration(out, declaration, release);
                var input = request.getEventGenesis();
                input.getIntentSha256().writeTo(out);
                issuer(out, input.getTargetWorkerId(), input.getTargetWorker(),
                        Sha256Digests.sha256().digest(request.toByteArray()));
            });
        }
    }

    public void issueGenesis(Genesis genesis, Instant deadline, MetaCallDeadline workflow) {
        SourceEffectPermit.enter(mutation(genesis.body(), deadline), SourceAuthorityEntered.Kind.EVENT_PUBLICATION,
                deadline, workflow);
    }

    public void requireGenesis(RealtimeEventPostingClient.Call call, Genesis genesis) {
        var source = genesis.declaration().source();
        var selection = ReadRealtimeEventPublicationRequest.newBuilder()
                .setPrincipal(genesis.declaration().actor()).setTenant(source.tenant())
                .setCatalog(source.catalog()).setSchema(source.schema()).setTable(source.table())
                .setTableId(source.tableId()).setCatalogRevision(source.deploymentRevision())
                .setCatalogIncarnation(source.deploymentIncarnation())
                .setOriginalEventStep(ByteString.copyFrom(genesis.body())).build();
        new RealtimeEventPostingClient(channel, route).requireCurrentStep(call, selection);
    }

    /** Both byte sequences are frozen before either object can be created. */
    public record MetadataPair(LanceDeclarationClient.Intent declaration, String release, int version,
            String membership, String workerId, WorkerExecutionIdentity worker, ByteString requestSha256,
            ByteString responseSha256, String transactionUuid, ByteString transaction, ByteString manifest) {
        public MetadataPair {
            if (version != 1 && version != 2 || requestSha256.size() != 32 || responseSha256.size() != 32
                    || transaction.isEmpty() || manifest.isEmpty()
                    || (long) transaction.size() + manifest.size()
                            > org.pangrova.protocol.catalog.NativeDatasetMutationCodec.MAX_METADATA_BYTES
                    || !java.util.UUID.fromString(transactionUuid).toString().equals(transactionUuid)) {
                throw invalid("Invalid original event metadata pair");
            }
            digestBytes(membership);
            digestBytes(release);
        }

        public String transactionPath() {
            return "_transactions/" + (version - 1) + "-" + transactionUuid + ".txn";
        }

        public String manifestPath() {
            return "_pangrova/prepared/" + membership + ".manifest";
        }

        private String checkedVersion(ExactReceipt receipt, String path, ByteString bytes) {
            var source = declaration.source();
            var uri = source.datasetUri() + "/" + path;
            if (!uri.equals(receipt.uri()) || !receipt.revision().matchesLocation(uri, bytes.size())
                    || !source.exactStorageScopeSha256().equals(receipt.revision().scopeSha256())
                    || !java.security.MessageDigest.isEqual(digestBytes(receipt.sha256()), sha(bytes))) {
                throw invalid("Event object differs from original Native metadata");
            }
            return receipt.revision().versionId();
        }

        private static byte[] sha(ByteString bytes) {
            var digest = Sha256Digests.sha256();
            bytes.asReadOnlyByteBufferList().forEach(digest::update);
            return digest.digest();
        }

        private byte[] step(int phase, ExactReceipt tx, ExactReceipt head) {
            return encode(out -> {
                out.writeShort(0);
                out.writeByte(1);
                writeDeclaration(out, declaration, release);
                out.writeByte(version);
                out.write(digestBytes(membership));
                issuer(out, workerId, worker, requestSha256.toByteArray());
                responseSha256.writeTo(out);
                text(out, transactionUuid, MAX_TEXT);
                out.writeLong(transaction.size());
                out.write(sha(transaction));
                out.writeLong(manifest.size());
                out.write(sha(manifest));
                out.writeByte(phase);
                if (phase >= 2) text(out, checkedVersion(tx, transactionPath(), transaction), MAX_TEXT);
                if (phase == 4) text(out, checkedVersion(head, manifestPath(), manifest), MAX_TEXT);
            });
        }
    }

    @FunctionalInterface
    public interface ObjectWriter {
        ExactReceipt write(String relativePath, ByteString bytes, Runnable enter);
    }

    public Verified transfer(MetadataPair pair, ObjectWriter writer, Instant deadline, MetaCallDeadline workflow) {
        var tx = writer.write(pair.transactionPath(), pair.transaction(), () -> SourceEffectPermit.enter(
                mutation(pair.step(1, null, null), deadline), SourceAuthorityEntered.Kind.EVENT_PUBLICATION,
                deadline, workflow));
        confirm(pair.step(2, tx, null), deadline, workflow);
        var manifest = writer.write(pair.manifestPath(), pair.manifest(), () -> SourceEffectPermit.enter(
                mutation(pair.step(3, tx, null), deadline), SourceAuthorityEntered.Kind.EVENT_PUBLICATION,
                deadline, workflow));
        confirm(pair.step(4, tx, manifest), deadline, workflow);
        return new Verified(manifest, tx);
    }

    private void confirm(byte[] body, Instant deadline, MetaCallDeadline workflow) {
        if (!mutation(body, deadline).mutate(deadline, workflow)) {
            throw new IllegalStateException("Original event object acknowledgement remains unconfirmed");
        }
    }

    SourceMutationCall<Boolean> mutation(byte[] body, Instant deadline) {
        var operation = ByteString.copyFrom(hash(OPERATION, body));
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_EVENT_PUBLICATION_VALUE, operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setEventPublication(command.envelope()).build();
        return new SourceMutationCall<>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!operation.equals(receipt.getEventPublicationSha256())) {
                throw invalid("Event receipt differs from the original step");
            }
            return true;
        }, reason -> {
            throw new IllegalStateException("Event initialization refused " + reason);
        }, false);
    }

    private static void observation(DataOutputStream out, Original original, Observation value) throws IOException {
        var wire = value.request();
        if (!wire.getPreparation().equals(original.preparation())
                || !wire.getExecutionOwner().equals(original.preparation().getExecutionOwner())
                || wire.getControlEpoch() != original.preparation().getControlEpoch()) {
            throw invalid("Event observation differs from the admitted preparation");
        }
        issuer(out, wire.getTargetWorkerId(), wire.getTargetWorker(), value.digest());
        wire.getJoinedResponseSha256().getDigest().writeTo(out);
        writePair(out, wire.getPreparation().getSource().getIntent().getPublicationIntentId(), value.outputs());
    }

    private static void writePair(DataOutputStream out, String membership, Verified pair) throws IOException {
        out.write(digestBytes(membership));
        new TransferObject(pair.manifest().revision(), pair.manifest().sha256()).encodeTo(out);
        new TransferObject(pair.transaction().revision(), pair.transaction().sha256()).encodeTo(out);
    }

    private static void issuer(DataOutputStream out, String id, WorkerExecutionIdentity worker, byte[] request)
            throws IOException {
        text(out, id, MAX_TEXT);
        text(out, worker.getAdmissionDomainId(), MAX_TEXT);
        text(out, worker.getIncarnationId(), MAX_TEXT);
        out.write(request);
    }
}
