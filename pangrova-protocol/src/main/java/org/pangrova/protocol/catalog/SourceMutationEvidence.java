package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceMutationSource;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** Host-only canonical projection of mutation wire evidence for catalog persistence. */
public final class SourceMutationEvidence {
    private SourceMutationEvidence() {}

    /** Immutable original request; the wire messages are owned by this codec, never by the JDBC implementation. */
    public static final class Request {
        private final PrepareSchemaEvolutionRequest schema;
        private final PrepareRowDeleteRequest row;

        private Request(PrepareSchemaEvolutionRequest schema, PrepareRowDeleteRequest row) {
            this.schema = schema;
            this.row = row;
        }

        /** Project the exact typed schema intent after canonical request validation. */
        public static Request schema(SourceSchemaEvolutionIntent intent, PrepareSchemaEvolutionRequest request) {
            NativeDatasetMutationCodec.requireRequest(request);
            if (!request.getExecutionId().equals(intent.executionId())
                    || !request.getSource().getAcceptedSnapshot().equals(
                        SourceSnapshotCodec.encode(intent.base().reference(), request.getCatalog()))) {
                throw new IllegalArgumentException("Schema mutation source differs from the original intent");
            }
            boolean same = false;
            if (intent.change() instanceof SourceSchemaEvolutionIntent.RenameColumn rename
                    && request.hasRenameField()) {
                var field = request.getRenameField();
                same = field.getFieldId() == rename.fieldId() && field.getSourceName().equals(rename.sourceName())
                        && field.getTargetName().equals(rename.targetName());
            } else if (intent.change() instanceof SourceSchemaEvolutionIntent.DropColumn drop
                    && request.hasDropField()) {
                var field = request.getDropField();
                same = field.getFieldId() == drop.fieldId() && field.getSourceName().equals(drop.sourceName());
            }
            if (!same) {
                throw new IllegalArgumentException("Schema mutation field operation differs from the original intent");
            }
            return new Request(request, null);
        }

        /** Project the exact selected row intent after canonical request validation. */
        public static Request row(SourceRowDeletionIntent intent, PrepareRowDeleteRequest request) {
            NativeDatasetMutationCodec.requireRequest(request);
            if (!request.getExecutionId().equals(intent.executionId())
                    || !request.getSource().getAcceptedSnapshot().equals(
                        SourceSnapshotCodec.encode(intent.base().reference(), request.getCatalog()))
                    || !request.getStableRowIdsList().equals(intent.stableRowIds())) {
                throw new IllegalArgumentException("Row deletion request differs from its exact original selected IDs");
            }
            return new Request(null, request);
        }

        /** Reopen the original persisted schema request, preserving canonical validation. */
        public static Request reopenSchema(SourceSchemaEvolutionIntent intent, byte[] bytes) {
            try {
                return schema(intent, PrepareSchemaEvolutionRequest.parseFrom(bytes));
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Stored original schema mutation bytes are malformed", malformed);
            }
        }

        /** Reopen the original persisted row request, preserving canonical validation. */
        public static Request reopenRow(SourceRowDeletionIntent intent, byte[] bytes) {
            try {
                return row(intent, PrepareRowDeleteRequest.parseFrom(bytes));
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Stored original row deletion bytes are malformed", malformed);
            }
        }

        private LanceMutationSource source() {
            return schema != null ? schema.getSource() : row.getSource();
        }

        private ExecutionOwnerIdentity owner() {
            return schema != null ? schema.getExecutionOwner() : row.getExecutionOwner();
        }

        public void requireSchema(SourceSchemaEvolutionIntent intent) {
            schema(intent, Objects.requireNonNull(schema));
        }

        public void requireRow(SourceRowDeletionIntent intent) {
            row(intent, Objects.requireNonNull(row));
        }

        public void requireResponse(Response result) {
            if (schema != null) response(Objects.requireNonNull(result.schema));
            else response(Objects.requireNonNull(result.row));
        }

        public byte[] bytes() { return schema != null ? schema.toByteArray() : row.toByteArray(); }
        public byte[] digest() { return Sha256Digests.sha256().digest(bytes()); }
        public String principal() {
            return (schema != null ? schema.getSecurity() : row.getSecurity()).getPrincipal();
        }
        public String ownerId() { return owner().getOwnerId(); }
        public String ownerIncarnation() { return owner().getOwnerIncarnation(); }
        public long fencingToken() { return owner().getFencingToken(); }
        public long deadlineEpochMs() {
            return schema != null ? schema.getDeadlineEpochMs() : row.getDeadlineEpochMs();
        }
        public String fingerprint() { return source().getIntent().getPublicationIntentId(); }
        public String transactionUuid() { return source().getIntent().getTransactionUuid(); }
        public long timestampEpochNanos() { return source().getIntent().getTimestampEpochNanos(); }
        public boolean same(Request other) {
            return Objects.equals(schema, other.schema) && Objects.equals(row, other.row);
        }

        /** Require the original accepted closure to match the canonical request evidence. */
        public void requireOriginalClosure(AcceptedSourceClosure original) {
            var encoded = source().getExactReceipts();
            if (encoded.getCompleteDataObjects() != original.dataObjects()
                    || !HexFormat.of().formatHex(encoded.getCompleteMembershipSha256().getDigest().toByteArray())
                        .equals(original.dataMembershipSha256())
                    || !encoded.getManifest().getRevision().equals(
                            ObjectRevisionCodec.encode(original.manifest().revision()))) {
                throw new IllegalArgumentException("Mutation wire differs from its original durable exact receipts");
            }
        }

        /** Reopen and validate the original persisted SDK response. */
        public Response reopenResponse(byte[] bytes) {
            try {
                return schema != null ? response(PrepareSchemaEvolutionResult.parseFrom(bytes))
                        : response(PrepareRowDeleteResult.parseFrom(bytes));
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Stored original mutation response is malformed", malformed);
            }
        }

        private Response response(PrepareSchemaEvolutionResult result) {
            var candidate = NativeDatasetMutationCodec.requireCandidate(Objects.requireNonNull(schema), result);
            return new Response(result, null, candidate, result.getTransactionBytes());
        }

        private Response response(PrepareRowDeleteResult result) {
            var candidate = NativeDatasetMutationCodec.requireCandidate(Objects.requireNonNull(row), result);
            return new Response(null, result, candidate, result.getTransactionBytes());
        }
    }

    /** Qualified original joined bytes plus the observed physical metadata identity, not publication authority. */
    public static final class Response {
        private final PrepareSchemaEvolutionResult schema;
        private final PrepareRowDeleteResult row;
        private final LanceMutationCandidate candidate;
        private final ByteString transaction;

        private Response(PrepareSchemaEvolutionResult schema, PrepareRowDeleteResult row,
                LanceMutationCandidate candidate, ByteString transaction) {
            this.schema = schema;
            this.row = row;
            this.candidate = candidate;
            this.transaction = transaction;
        }

        public byte[] bytes() { return schema != null ? schema.toByteArray() : row.toByteArray(); }
        public byte[] digest() { return Sha256Digests.sha256().digest(bytes()); }
        public byte[] manifestDigest() { return candidate.getCandidateManifestSha256().getDigest().toByteArray(); }
        public String transactionRelativePath() { return candidate.getTransactionRelativePath(); }
        public boolean same(Response other) {
            return Objects.equals(schema, other.schema) && Objects.equals(row, other.row);
        }

        /** Require independently observed physical outputs to match the original SDK bytes. */
        public void requireSchemaOutputProof(LanceSchemaEvolutionCandidateProof proof) {
            var manifest = proof.targetManifest();
            var txn = proof.targetTransaction();
            var hex = HexFormat.of();
            if (manifest.revision().sizeBytes() != candidate.getCandidateManifestBytes().size()
                    || !manifest.sha256().equals(hex.formatHex(manifestDigest()))
                    || txn.revision().sizeBytes() != transaction.size()
                    || !txn.sha256().equals(hex.formatHex(candidate.getTransactionSha256().getDigest().toByteArray()))
                    || !txn.uri().equals(proof.intent().base().reference().datasetUri() + "/"
                            + transactionRelativePath())) {
                throw new IllegalArgumentException("Schema mutation object receipts differ from original SDK bytes");
            }
        }
    }

    public record Issuance(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            Request request, Optional<Response> joined, boolean firstDispatch) {
        public Issuance {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(request);
            joined = Objects.requireNonNull(joined);
            if (firstDispatch && joined.isPresent()) {
                throw new IllegalArgumentException("Joined mutation cannot be dispatched again");
            }
        }

        public static Issuance schema(SourceSchemaEvolutionIntent intent, SourceSchemaMutationAuthority.Issued issued) {
            var request = Request.schema(intent, issued.request());
            return new Issuance(issued.reservation(), issued.invocation(), request,
                    issued.joined().map(request::response), issued.firstDispatch());
        }

        public static Issuance row(SourceRowDeletionIntent intent, SourceRowDeletionAuthority.Issued issued) {
            var request = Request.row(intent, issued.request());
            return new Issuance(issued.reservation(), issued.invocation(), request,
                    issued.joined().map(request::response), issued.firstDispatch());
        }

        public Issuance joined(Response result) {
            return new Issuance(reservation, invocation, request, Optional.of(result), false);
        }

        SourceSchemaMutationAuthority.Issued schema() {
            return new SourceSchemaMutationAuthority.Issued(reservation, invocation,
                    Objects.requireNonNull(request.schema), joined.map(response -> response.schema), firstDispatch);
        }

        SourceRowDeletionAuthority.Issued row() {
            return new SourceRowDeletionAuthority.Issued(reservation, invocation,
                    Objects.requireNonNull(request.row), joined.map(response -> response.row), firstDispatch);
        }

        public SourceMutationOutput expectedSchemaOutput(SourceMutationOutputKind kind) {
            return SourceMutationOutput.expected(schema(), kind);
        }

        public SourceMutationOutput expectedRowOutput(SourceMutationOutputKind kind) {
            var issued = row();
            return SourceMutationOutput.frozenRowDeletion(reservation, issued.request(),
                    issued.joined().orElseThrow(), kind).output();
        }
    }

    public static Response joinSchema(Issuance original, PrepareSchemaEvolutionResult result) {
        return original.request().response(result);
    }

    public static Response joinRow(Issuance original, PrepareRowDeleteResult result) {
        return original.request().response(result);
    }
}
