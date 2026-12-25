package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.InstallCatalogConfigQualificationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailable;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.SourceBootstrapComplete;
import org.pangrova.protocol.meta.v1.SourceBootstrapImport;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationRequest;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationResponse;
import org.pangrova.protocol.meta.v1.SourceBootstrapServiceGrpc;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.TimeUnit;


/**
 * Typed original root-admin source bootstrap and independent catalog-config
 * qualification on the one selected authenticated Meta channel. Only the
 * configured mTLS administrator and exact pending source route are admitted;
 * no provider credential or alternate authority is created here.
 */
@Internal
public final class SourceBootstrapAuthorityClient {
    private static final int MAX_REQUEST = 2 * 1024 * 1024;
    private static final int MAX_RESPONSE = 16 * 1024;
    private static final int MAX_SIGNED_ARTIFACT_BYTES = 1280 * 1024;
    private static final MethodDescriptor<InstallCatalogConfigQualificationRequest, SourceBootstrapMutationResponse>
            INSTALL_QUALIFICATION = MetaWireCodec.strict(
            SourceBootstrapServiceGrpc.getInstallCatalogConfigQualificationMethod(),
            SourceBootstrapMutationResponse.parser(), MAX_RESPONSE);
    private static final MethodDescriptor<SourceBootstrapMutationRequest, SourceBootstrapMutationResponse> MUTATE =
            MetaWireCodec.strict(SourceBootstrapServiceGrpc.getMutateSourceBootstrapMethod(),
                    SourceBootstrapMutationResponse.parser(), MAX_RESPONSE);

    public sealed interface Result permits Receipt, Unavailable {}

    public sealed interface Outcome permits Page, Complete, CatalogConfig {}

    public record Page(byte[] progressSha256) implements Outcome {
        public Page { progressSha256 = progressSha256.clone(); }
        public byte[] progressSha256() { return progressSha256.clone(); }
    }

    public record Complete(byte[] receiptSha256) implements Outcome {
        public Complete { receiptSha256 = receiptSha256.clone(); }
        public byte[] receiptSha256() { return receiptSha256.clone(); }
    }

    public record CatalogConfig(byte[] policySha256, byte[] acceptanceSha256) implements Outcome {
        public CatalogConfig {
            policySha256 = policySha256.clone();
            acceptanceSha256 = acceptanceSha256.clone();
        }
        public byte[] policySha256() { return policySha256.clone(); }
        public byte[] acceptanceSha256() { return acceptanceSha256.clone(); }
    }

    public record Receipt(byte[] operationId, byte[] intentSha256, Instant originalDeadline,
            long appliedRevision, Outcome outcome) implements Result {
        public Receipt {
            operationId = operationId.clone();
            intentSha256 = intentSha256.clone();
            Objects.requireNonNull(originalDeadline);
            Objects.requireNonNull(outcome);
        }
        public byte[] operationId() { return operationId.clone(); }
        public byte[] intentSha256() { return intentSha256.clone(); }
    }

    public record Unavailable(RootRecoveryUnavailableReason reason) implements Result {}

    private final Channel selected;
    private final MetaRoute rootRoute;
    private final ByteString localLeaf;
    private final long administratorRevision;

    SourceBootstrapAuthorityClient(Channel selected, MetaRoute rootRoute, ByteString localLeaf,
            long administratorRevision) {
        this.selected = Objects.requireNonNull(selected);
        this.rootRoute = Objects.requireNonNull(rootRoute);
        this.localLeaf = Objects.requireNonNull(localLeaf);
        if (localLeaf.size() != 32 || administratorRevision <= 0) {
            throw new IllegalArgumentException("Invalid source bootstrap administrator identity");
        }
        this.administratorRevision = administratorRevision;
    }

    /** Install one independently signed catalog-config provider qualification under the pending source route. */
    public Result installCatalogConfigQualification(MetaRoute targetRoute, byte[] operationId,
            SourceBootstrapCodec.SourcePolicy policy, byte[] signerPublicKey, byte[] acceptanceBody,
            byte[] signature, Instant deadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(targetRoute);
        Objects.requireNonNull(policy);
        Objects.requireNonNull(signerPublicKey);
        Objects.requireNonNull(acceptanceBody);
        Objects.requireNonNull(signature);
        if (operationId == null || operationId.length == 0 || operationId.length > 128) {
            throw new IllegalArgumentException("Invalid catalog config qualification operation ID");
        }
        requireNonzeroDigest(signerPublicKey, "catalog signer key");
        if (signature.length != 64) throw new IllegalArgumentException("Invalid catalog config signature");
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        byte[] intent = SourceBootstrapCodec.catalogConfigIntentDigest(targetRoute, operationId, chosen, policy,
                localLeaf.toByteArray(), administratorRevision, signerPublicKey, acceptanceBody, signature);
        var request = InstallCatalogConfigQualificationRequest.newBuilder()
                .setRootRoute(CurrentAnchorReplyCodec.encodeRoute(rootRoute))
                .setTargetRoute(CurrentAnchorReplyCodec.encodeRoute(targetRoute))
                .setOperationId(ByteString.copyFrom(operationId))
                .setOriginalAdminCertificateSha256(localLeaf)
                .setOriginalAdminEnrollmentRevision(administratorRevision)
                .setAbsoluteDeadline(at(chosen))
                .setIntentSha256(ByteString.copyFrom(intent))
                .setScopePolicySha256(ByteString.copyFrom(policy.commitment()))
                .setSignerPublicKey(ByteString.copyFrom(signerPublicKey))
                .setCanonicalOriginalAcceptance(ByteString.copyFrom(acceptanceBody))
                .setDetachedSignature(ByteString.copyFrom(signature))
                .build();
        requireRequest(request);
        var response = unary(INSTALL_QUALIFICATION, request, chosen, workflow);
        return receipt(response, operationId, intent, chosen,
                SourceBootstrapMutationReceipt.OutcomeCase.CATALOG_QUALIFICATION, policy.commitment());
    }

    /** Import one canonical signed initial source bootstrap page at the exact next ordinal. */
    public Result importPage(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            SourceBootstrapCodec.SourcePolicy policy, int ordinal, byte[] signedPage, Instant deadline,
            MetaCallDeadline workflow) {
        Objects.requireNonNull(targetRoute);
        Objects.requireNonNull(pending);
        Objects.requireNonNull(policy);
        if (signedPage == null || signedPage.length == 0 || signedPage.length > MAX_SIGNED_ARTIFACT_BYTES) {
            throw new IllegalArgumentException("Invalid signed source bootstrap page");
        }
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        byte[] intent = SourceBootstrapCodec.bootstrapIntentDigest(localLeaf.toByteArray(), administratorRevision,
                chosen, targetRoute, true, signedPage);
        var request = bootstrapRequest(targetRoute, chosen, intent)
                .setImportPage(SourceBootstrapImport.newBuilder()
                        .setSignedCanonicalPage(ByteString.copyFrom(signedPage)))
                .build();
        requireRequest(request);
        var response = unary(MUTATE, request, chosen, workflow);
        byte[] operation = SourceBootstrapCodec.pageOperationId(pending, policy, ordinal);
        return receipt(response, operation, intent, chosen, SourceBootstrapMutationReceipt.OutcomeCase.PAGE, null);
    }

    /** Commit the independently signed readback evidence completing the initial source import. */
    public Result verifyComplete(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            SourceBootstrapCodec.SourcePolicy policy, byte[] signedEvidence, Instant deadline,
            MetaCallDeadline workflow) {
        Objects.requireNonNull(targetRoute);
        Objects.requireNonNull(pending);
        Objects.requireNonNull(policy);
        if (signedEvidence == null || signedEvidence.length == 0
                || signedEvidence.length > MAX_SIGNED_ARTIFACT_BYTES) {
            throw new IllegalArgumentException("Invalid signed source bootstrap evidence");
        }
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        byte[] intent = SourceBootstrapCodec.bootstrapIntentDigest(localLeaf.toByteArray(), administratorRevision,
                chosen, targetRoute, false, signedEvidence);
        var request = bootstrapRequest(targetRoute, chosen, intent)
                .setVerifyComplete(SourceBootstrapComplete.newBuilder()
                        .setSignedCanonicalEvidence(ByteString.copyFrom(signedEvidence)))
                .build();
        requireRequest(request);
        var response = unary(MUTATE, request, chosen, workflow);
        byte[] operation = SourceBootstrapCodec.evidenceOperationId(pending, policy);
        return receipt(response, operation, intent, chosen, SourceBootstrapMutationReceipt.OutcomeCase.COMPLETE, null);
    }

    private SourceBootstrapMutationRequest.Builder bootstrapRequest(MetaRoute targetRoute, Instant chosen,
            byte[] intent) {
        return SourceBootstrapMutationRequest.newBuilder()
                .setRootRoute(CurrentAnchorReplyCodec.encodeRoute(rootRoute))
                .setTargetRoute(CurrentAnchorReplyCodec.encodeRoute(targetRoute))
                .setOriginalAdminCertificateSha256(localLeaf)
                .setOriginalAdminEnrollmentRevision(administratorRevision)
                .setAbsoluteDeadline(at(chosen))
                .setIntentSha256(ByteString.copyFrom(intent));
    }

    private Result receipt(SourceBootstrapMutationResponse response, byte[] operationId, byte[] intent,
            Instant chosen, SourceBootstrapMutationReceipt.OutcomeCase expected, byte[] policySha256) {
        if (response.hasUnavailable()) {
            return new Unavailable(requireUnavailable(response.getUnavailable()));
        }
        if (!response.hasReceipt()) throw invalid("Missing source bootstrap mutation receipt");
        var receipt = response.getReceipt();
        if (!receipt.getOperationId().equals(ByteString.copyFrom(operationId))
                || receipt.getIntentSha256().size() != 32
                || !receipt.getIntentSha256().equals(ByteString.copyFrom(intent))
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(at(chosen))
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || receipt.getOutcomeCase() != expected) {
            throw invalid("Source bootstrap receipt does not bind the exact original operation");
        }
        Outcome outcome = switch (receipt.getOutcomeCase()) {
            case PAGE -> {
                byte[] progress = receipt.getPage().getProgressSha256().toByteArray();
                requireNonzeroDigest(progress, "page progress SHA-256");
                yield new Page(progress);
            }
            case COMPLETE -> {
                byte[] complete = receipt.getComplete().getReceiptSha256().toByteArray();
                requireNonzeroDigest(complete, "complete receipt SHA-256");
                yield new Complete(complete);
            }
            case CATALOG_QUALIFICATION -> {
                byte[] policy = receipt.getCatalogQualification().getPolicySha256().toByteArray();
                byte[] acceptance = receipt.getCatalogQualification().getAcceptanceSha256().toByteArray();
                requireNonzeroDigest(policy, "catalog config policy SHA-256");
                requireNonzeroDigest(acceptance, "catalog config acceptance SHA-256");
                if (!Arrays.equals(policy, policySha256)) {
                    throw invalid("Catalog config qualification policy differs from exact request");
                }
                yield new CatalogConfig(policy, acceptance);
            }
            default -> throw invalid("Missing source bootstrap receipt outcome");
        };
        return new Receipt(receipt.getOperationId().toByteArray(), receipt.getIntentSha256().toByteArray(),
                CurrentAnchorReplyCodec.decodeInstant(receipt.getOriginalDeadline()),
                receipt.getAppliedRevision(), outcome);
    }

    private static RootRecoveryUnavailableReason requireUnavailable(RootRecoveryUnavailable unavailable) {
        var reason = unavailable.getReason();
        if (reason == RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_UNSPECIFIED
                || reason == RootRecoveryUnavailableReason.UNRECOGNIZED) {
            throw invalid("Unknown source bootstrap rejection");
        }
        return reason;
    }

    private void requireRequest(com.google.protobuf.Message request) {
        MetaWireCodec.requireKnown(request);
        if (request.getSerializedSize() > MAX_REQUEST) {
            throw new IllegalArgumentException("Source bootstrap request exceeds frame bound");
        }
    }

    private <Q extends com.google.protobuf.Message, S extends com.google.protobuf.Message> S unary(
            MethodDescriptor<Q, S> method, Q request, Instant chosen, MetaCallDeadline workflow) {
        workflow.limit(chosen);
        var response = ClientCalls.blockingUnaryCall(selected, method, CallOptions.DEFAULT
                .withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        return response;
    }

    private static void requireNonzeroDigest(byte[] value, String label) {
        if (value == null || value.length != 32) throw new IllegalArgumentException("Invalid " + label);
        for (byte b : value) {
            if (b != 0) return;
        }
        throw new IllegalArgumentException("Zero " + label);
    }

    private static org.pangrova.protocol.meta.v1.AnchorInstant at(Instant value) {
        return org.pangrova.protocol.meta.v1.AnchorInstant.newBuilder()
                .setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
