package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.InstallCatalogConfigQualificationRequest;
import org.pangrova.protocol.meta.v1.ResolveCatalogConfigQualificationRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceBootstrapRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceBootstrapResponse;
import org.pangrova.protocol.meta.v1.RootRecoveryOperationMissing;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.SourceBootstrapComplete;
import org.pangrova.protocol.meta.v1.SourceBootstrapImport;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationRequest;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationResponse;
import org.pangrova.protocol.meta.v1.SourceBootstrapServiceGrpc;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.RootRecoveryAuthorityClient.requireMissing;
import static org.pangrova.metastore.client.RootRecoveryAuthorityClient.requireUnavailable;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceAuthorityChecks.requireNonzeroDigest;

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

    private static final MethodDescriptor<ResolveCatalogConfigQualificationRequest, ResolveSourceBootstrapResponse>
            RESOLVE_QUALIFICATION = MetaWireCodec.strict(
            SourceBootstrapServiceGrpc.getResolveCatalogConfigQualificationMethod(),
            ResolveSourceBootstrapResponse.parser(), MAX_RESPONSE);
    private static final MethodDescriptor<ResolveSourceBootstrapRequest, ResolveSourceBootstrapResponse> RESOLVE =
            MetaWireCodec.strict(SourceBootstrapServiceGrpc.getResolveSourceBootstrapMethod(),
                    ResolveSourceBootstrapResponse.parser(), MAX_RESPONSE);

    public sealed interface Resolution permits Result, Missing {}

    public sealed interface Result extends Resolution permits Receipt, Unavailable {}

    /** Observed absence at this applied cut, never permission to submit a replacement. */
    public record Missing(RootRecoveryOperationMissing observation) implements Resolution {}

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
        var request = qualification(targetRoute, operationId, policy, signerPublicKey, acceptanceBody,
                signature, deadline);
        return Expected.qualification(request).mutation(unary(INSTALL_QUALIFICATION, request,
                CurrentAnchorReplyCodec.decodeInstant(request.getAbsoluteDeadline()), workflow));
    }

    /** Read the receipt for the original independently signed provider qualification. */
    public Resolution resolveCatalogConfigQualification(MetaRoute targetRoute, byte[] operationId,
            SourceBootstrapCodec.SourcePolicy policy, byte[] signerPublicKey, byte[] acceptanceBody,
            byte[] signature, Instant originalDeadline, Instant statusDeadline, MetaCallDeadline workflow) {
        var original = qualification(targetRoute, operationId, policy, signerPublicKey, acceptanceBody,
                signature, originalDeadline);
        Instant status = statusDeadline.truncatedTo(ChronoUnit.MICROS);
        var request = ResolveCatalogConfigQualificationRequest.newBuilder()
                .setOriginal(original).setStatusDeadline(at(status)).build();
        return Expected.qualification(original).resolution(unary(RESOLVE_QUALIFICATION, request, status, workflow));
    }

    private InstallCatalogConfigQualificationRequest qualification(MetaRoute targetRoute, byte[] operationId,
            SourceBootstrapCodec.SourcePolicy policy, byte[] signerPublicKey, byte[] acceptanceBody,
            byte[] signature, Instant deadline) {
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
        return InstallCatalogConfigQualificationRequest.newBuilder()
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
    }

    /** Import one canonical signed initial source bootstrap page at the exact next ordinal. */
    public Result importPage(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            SourceBootstrapCodec.SourcePolicy policy, int ordinal, byte[] signedPage, Instant deadline,
            MetaCallDeadline workflow) {
        var request = bootstrapRequest(targetRoute, pending, deadline, true, signedPage);
        return mutate(request, SourceBootstrapCodec.pageOperationId(pending, policy, ordinal), workflow);
    }

    /** Query only the exact original signed page under a separately bounded status read. */
    public Resolution resolveImportPage(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            SourceBootstrapCodec.SourcePolicy policy, int ordinal, byte[] signedPage,
            Instant originalDeadline, Instant statusDeadline, MetaCallDeadline workflow) {
        var original = bootstrapRequest(targetRoute, pending, originalDeadline, true, signedPage);
        return resolve(original, SourceBootstrapCodec.pageOperationId(pending, policy, ordinal),
                statusDeadline, workflow);
    }

    /** Commit the independently signed readback evidence completing the initial source import. */
    public Result verifyComplete(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            SourceBootstrapCodec.SourcePolicy policy, byte[] signedEvidence, Instant deadline,
            MetaCallDeadline workflow) {
        var request = bootstrapRequest(targetRoute, pending, deadline, false, signedEvidence);
        return mutate(request, SourceBootstrapCodec.evidenceOperationId(pending, policy), workflow);
    }

    /** Resolve the exact signed completion evidence without dispatching any new work. */
    public Resolution resolveVerifyComplete(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            SourceBootstrapCodec.SourcePolicy policy, byte[] signedEvidence,
            Instant originalDeadline, Instant statusDeadline, MetaCallDeadline workflow) {
        var original = bootstrapRequest(targetRoute, pending, originalDeadline, false, signedEvidence);
        return resolve(original, SourceBootstrapCodec.evidenceOperationId(pending, policy), statusDeadline, workflow);
    }

    private SourceBootstrapMutationRequest bootstrapRequest(MetaRoute targetRoute, SourceBootstrapCodec.Pending pending,
            Instant deadline, boolean importPage, byte[] signedArtifact) {
        if (!pending.route().equals(targetRoute)) throw new IllegalArgumentException("Changed pending source route");
        if (signedArtifact == null || signedArtifact.length == 0 || signedArtifact.length > MAX_SIGNED_ARTIFACT_BYTES) {
            throw new IllegalArgumentException("Invalid signed source bootstrap artifact");
        }
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        byte[] intent = SourceBootstrapCodec.bootstrapIntentDigest(localLeaf.toByteArray(), administratorRevision,
                chosen, targetRoute, importPage, signedArtifact);
        var request = SourceBootstrapMutationRequest.newBuilder()
                .setRootRoute(CurrentAnchorReplyCodec.encodeRoute(rootRoute))
                .setTargetRoute(CurrentAnchorReplyCodec.encodeRoute(targetRoute))
                .setOriginalAdminCertificateSha256(localLeaf)
                .setOriginalAdminEnrollmentRevision(administratorRevision)
                .setAbsoluteDeadline(at(chosen))
                .setIntentSha256(ByteString.copyFrom(intent));
        ByteString artifact = ByteString.copyFrom(signedArtifact);
        if (importPage) {
            request.setImportPage(SourceBootstrapImport.newBuilder().setSignedCanonicalPage(artifact));
        } else {
            request.setVerifyComplete(SourceBootstrapComplete.newBuilder().setSignedCanonicalEvidence(artifact));
        }
        return request.build();
    }

    private Result mutate(SourceBootstrapMutationRequest request, byte[] operation, MetaCallDeadline workflow) {
        return Expected.bootstrap(request, operation).mutation(unary(MUTATE, request,
                CurrentAnchorReplyCodec.decodeInstant(request.getAbsoluteDeadline()), workflow));
    }

    private Resolution resolve(SourceBootstrapMutationRequest original, byte[] operation,
            Instant statusDeadline, MetaCallDeadline workflow) {
        Instant status = statusDeadline.truncatedTo(ChronoUnit.MICROS);
        var request = ResolveSourceBootstrapRequest.newBuilder().setOriginal(original)
                .setStatusDeadline(at(status)).build();
        return Expected.bootstrap(original, operation).resolution(unary(RESOLVE, request, status, workflow));
    }

    private record Expected(ByteString operationId, ByteString intent, AnchorInstant deadline,
            long directoryRevision, SourceBootstrapMutationReceipt.OutcomeCase expected, ByteString policySha256) {
        static Expected qualification(InstallCatalogConfigQualificationRequest request) {
            return new Expected(request.getOperationId(), request.getIntentSha256(), request.getAbsoluteDeadline(),
                    request.getTargetRoute().getDirectoryRevision(),
                    SourceBootstrapMutationReceipt.OutcomeCase.CATALOG_QUALIFICATION, request.getScopePolicySha256());
        }

        static Expected bootstrap(SourceBootstrapMutationRequest request, byte[] operation) {
            return new Expected(ByteString.copyFrom(operation), request.getIntentSha256(), request.getAbsoluteDeadline(),
                    request.getTargetRoute().getDirectoryRevision(),
                    request.hasImportPage() ? SourceBootstrapMutationReceipt.OutcomeCase.PAGE
                            : SourceBootstrapMutationReceipt.OutcomeCase.COMPLETE, ByteString.EMPTY);
        }

        Result mutation(SourceBootstrapMutationResponse response) {
            return switch (response.getResultCase()) {
                case RECEIPT -> receipt(response.getReceipt());
                case UNAVAILABLE -> new Unavailable(requireUnavailable(response.getUnavailable()));
                default -> throw invalid("Missing source bootstrap mutation receipt");
            };
        }

        Resolution resolution(ResolveSourceBootstrapResponse response) {
            return switch (response.getResultCase()) {
                case RECEIPT -> receipt(response.getReceipt());
                case MISSING -> {
                    var missing = requireMissing(response.getMissing(), operationId, directoryRevision);
                    if (!intent.equals(missing.getIntentSha256())) throw invalid("Changed missing bootstrap intent");
                    yield new Missing(missing);
                }
                case UNAVAILABLE -> new Unavailable(requireUnavailable(response.getUnavailable()));
                default -> throw invalid("Missing source bootstrap status");
            };
        }

        private Receipt receipt(SourceBootstrapMutationReceipt receipt) {
            if (!receipt.getOperationId().equals(operationId)
                    || receipt.getIntentSha256().size() != 32
                    || !receipt.getIntentSha256().equals(intent)
                    || !receipt.hasOriginalDeadline()
                    || !receipt.getOriginalDeadline().equals(deadline)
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
                    if (!receipt.getCatalogQualification().getPolicySha256().equals(policySha256)) {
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
        requireRequest(request);
        var response = ClientCalls.blockingUnaryCall(selected, method, CallOptions.DEFAULT
                .withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        return response;
    }

    private static AnchorInstant at(Instant value) {
        return AnchorInstant.newBuilder()
                .setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }
}
