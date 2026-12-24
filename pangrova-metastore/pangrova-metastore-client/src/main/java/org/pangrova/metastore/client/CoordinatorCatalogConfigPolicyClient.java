package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyResponse;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Current immutable provider policy in the same authoritative catalog workflow, not a storage grant. */
final class CoordinatorCatalogConfigPolicyClient {
    private static final int MAX_FRAME = 32 * 1024;
    private static final int MAX_CONFIG_PREFIX_CHARS = 800;
    private static final MethodDescriptor<ReadCoordinatorCatalogConfigPolicyRequest,
            ReadCoordinatorCatalogConfigPolicyResponse> READ = MetaWireCodec.strict(
                    CoordinatorMembershipServiceGrpc.getReadCoordinatorCatalogConfigPolicyMethod(),
                    ReadCoordinatorCatalogConfigPolicyResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final MetaRoute registry;

    CoordinatorCatalogConfigPolicyClient(Channel channel, MetaRoute registry) {
        this.channel = channel;
        this.registry = registry;
    }

    VerifiedCoordinatorCatalogConfigPolicy read(CoordinatorMembershipReceipt member, WorkerReadCut selected,
            MetaCallDeadline workflow) {
        CoordinatorMembershipIntentCodec.requireFence(member.getFence());
        long remaining = workflow.remainingNanos();
        Instant absolute = Instant.now().plusNanos(remaining);
        Instant cutExpiry = CurrentAnchorReplyCodec.decodeInstant(selected.getExpiresAt());
        if (cutExpiry.isBefore(absolute)) {
            absolute = cutExpiry;
        }
        var request = ReadCoordinatorCatalogConfigPolicyRequest.newBuilder()
                .setRegistryRoute(CurrentAnchorReplyCodec.encodeRoute(registry)).setExpected(member.getFence())
                .setAbsoluteDeadline(AnchorInstant.newBuilder().setEpochSecond(absolute.getEpochSecond())
                        .setNano(absolute.getNano())).build();
        var response = ClientCalls.blockingUnaryCall(channel, READ, CallOptions.DEFAULT.withDeadlineAfter(
                Math.min(workflow.remainingNanos(), TimeUnit.SECONDS.toNanos(5)), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        try {
            if (response.hasUnavailable()) {
                int reason = response.getUnavailable().getReasonValue();
                require(reason > 0 && reason <= 6, "Unknown catalog policy unavailable reason");
                throw Status.UNAVAILABLE.withDescription("Current catalog config qualification unavailable")
                        .asRuntimeException();
            }
            require(response.hasPolicy(), "Missing current catalog config qualification");
            var policy = response.getPolicy();
            require(policy.hasCut() && (policy.getProvider() == CoordinatorCatalogConfigPolicy.Provider.S3
                    || policy.getProvider() == CoordinatorCatalogConfigPolicy.Provider.OSS),
                    "Missing catalog config provider or selected cut");
            require(!policy.getKeyPrefix().isEmpty() && policy.getKeyPrefix().length() <= MAX_CONFIG_PREFIX_CHARS,
                    "Missing bounded catalog config provider prefix");
            CoordinatorMembershipIntentCodec.nonzeroDigest(policy.getScopeSha256());
            CoordinatorMembershipIntentCodec.nonzeroDigest(policy.getProviderPolicySha256());
            CoordinatorMembershipIntentCodec.nonzeroDigest(policy.getSourceScopePolicySha256());
            CoordinatorMembershipIntentCodec.nonzeroDigest(policy.getQualificationSha256());
            CoordinatorMembershipIntentCodec.nonzeroDigest(policy.getAcceptanceSha256());
            var cut = policy.getCut();
            Instant expires = CoordinatorCatalogBaselineClient.requireCut(request.getRegistryRoute(), cut, absolute);
            require(cut.getRoute().equals(selected.getRoute()) && cut.getGeneration() == selected.getGeneration()
                    && cut.getActivationVersion() == selected.getActivationVersion()
                    && RegistryReplyCodec.covers(selected.getApplied(), cut.getApplied()),
                    "Catalog policy differs from the selected fixed source activation");
            workflow.limit(expires);
            workflow.requireLive();
            return new VerifiedCoordinatorCatalogConfigPolicy(policy, workflow);
        } catch (IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Invalid current catalog config qualification")
                    .withCause(malformed).asRuntimeException();
        }
    }
    static void requireUnchanged(VerifiedCoordinatorCatalogConfigPolicy initial,
            VerifiedCoordinatorCatalogConfigPolicy confirmed) {
        initial.requireLive();
        confirmed.requireLive();
        require(initial.sameWorkflow(confirmed), "Catalog policy recheck changed original workflow");
        var first = initial.observation();
        var current = confirmed.observation();
        var oldCut = first.getCut();
        var newCut = current.getCut();
        require(first.getProvider() == current.getProvider()
                && first.getKeyPrefix().equals(current.getKeyPrefix())
                && CoordinatorMembershipIntentCodec.digestEquals(first.getScopeSha256(), current.getScopeSha256())
                && CoordinatorMembershipIntentCodec.digestEquals(first.getProviderPolicySha256(),
                        current.getProviderPolicySha256())
                && CoordinatorMembershipIntentCodec.digestEquals(first.getSourceScopePolicySha256(),
                        current.getSourceScopePolicySha256())
                && CoordinatorMembershipIntentCodec.digestEquals(first.getQualificationSha256(),
                        current.getQualificationSha256())
                && CoordinatorMembershipIntentCodec.digestEquals(first.getAcceptanceSha256(),
                        current.getAcceptanceSha256())
                && oldCut.getRoute().equals(newCut.getRoute()) && oldCut.getGeneration() == newCut.getGeneration()
                && oldCut.getActivationVersion() == newCut.getActivationVersion()
                && RegistryReplyCodec.covers(oldCut.getApplied(), newCut.getApplied()),
                "Catalog config qualification changed during original installation");
    }
}
