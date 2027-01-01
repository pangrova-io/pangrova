package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.*;
import org.pangrova.metastore.client.*;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.server.bootstrap.VerifiedSdkWriteDeployment;

import java.io.*;
import java.time.*;
import java.util.*;

/** Only an already provisioned, independently enrolled observer may run this read-only SDK pass. */
record MetaFreshNativeObserver(
        SourcePublicationAuthorityClient client,
        List<Store> providers,
        VerifiedSdkWriteDeployment iceberg,
        VerifiedSdkWriteDeployment paimon,
        long byteBudget) {
    record Store(ObjectLocation location, ObjectStoreAccessorProvider provider) {
        Store {
            Objects.requireNonNull(location);
            Objects.requireNonNull(provider);
            if (location.profile().type() != provider.storageType()) throw denied();
        }

        boolean matches(String root, String scope) {
            return root.equals("s3://" + location.profile().bucket() + "/" + location.baseKey())
                    && scope.equals(location.revisionScopeSha256());
        }
    }

    MetaFreshNativeObserver {
        providers = List.copyOf(providers);
        if (providers.size() < 2
                || providers.size() > 9
                || byteBudget <= 0
                || iceberg.qualification().writer() != OriginalSdkWriter.ICEBERG_112
                || paimon.qualification().writer() != OriginalSdkWriter.PAIMON_211) throw denied();
    }

    /**
     * Each argument is the original administrator-issued reservation or its original committed cut.
     */
    SourcePublicationAuthorityClient.Mutation observe(
            ManagedFormatIntentCodec.PolicyInstall reservation,
            long reservedAt,
            OptionalLong previousPhysical,
            Instant deadline,
            MetaCallDeadline flow)
            throws IOException {
        return observe(reservation, reservedAt, previousPhysical, deadline, flow, false);
    }

    /**
     * A physical-only invocation reports its own committed revision before a later, separately
     * requested semantic witness can depend on it.
     */
    SourcePublicationAuthorityClient.Mutation observe(
            ManagedFormatIntentCodec.PolicyInstall reservation,
            long reservedAt,
            OptionalLong previousPhysical,
            Instant deadline,
            MetaCallDeadline flow,
            boolean physicalOnly)
            throws IOException {
        if (physicalOnly && previousPhysical.isPresent()) throw denied();
        var plan =
                client.readNativeOrigin(reservation, reservedAt, previousPhysical, deadline, flow);
        var exact = plan.exactObjects();
        if (exact.size() != 5
                || exact.get(2).revision().sizeBytes() > 32768
                || exact.get(3).revision().sizeBytes() > 32768) throw denied();
        Store proof = select(plan.proofRoot(), plan.scopeSha256());
        var control = proof.provider().accessor(proof.location().profile());
        if (!control.supportsExactVersionReads()) throw denied();
        var roster = new ByteArrayOutputStream();
        var policy = new ByteArrayOutputStream();
        Runnable current =
                () -> {
                    try {
                        client.readNativeOrigin(
                                reservation, reservedAt, previousPhysical, deadline, flow);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                };
        try {
            var physical =
                    plan.witnessOriginalBytes(
                            byteBudget,
                            flow::requireLive,
                            ref -> {
                                current.run();
                                var r = ref.revision();
                                var l = proof.location();
                                String key = l.requireRevisionPath(control.storageType(), r);
                                var actual = control.statRevision(l, r);
                                if (!key.equals(actual.path())
                                        || actual.size() != r.sizeBytes()
                                        || !r.versionId().equals(actual.immutableVersionId()))
                                    throw denied();
                                OutputStream sink =
                                        ref.equals(exact.get(2))
                                                ? roster
                                                : ref.equals(exact.get(3))
                                                        ? policy
                                                        : OutputStream.nullOutputStream();
                                return ExactObjectRangeTransfer.streamRevisionTo(
                                        control,
                                        l,
                                        r,
                                        4L * 1024 * 1024,
                                        sink,
                                        n -> flow.requireLive(),
                                        n -> flow.requireLive(),
                                        flow::requireLive);
                            });
            String observerEndpoint = proof.location().profile().endpoint();
            var sources =
                    FreshNativeOrigin.originals(
                            plan,
                            reservation,
                            roster.toByteArray(),
                            policy.toByteArray(),
                            iceberg.acceptanceSha256(),
                            paimon.acceptanceSha256(),
                            observerEndpoint);
            var inputs = new ArrayList<FreshNativeOrigin.Provider>();
            inputs.add(sources.proof());
            inputs.addAll(sources.data());
            if (inputs.size() != providers.size()) throw denied();
            for (var input : inputs) {
                var store = select(input.root(), input.scope());
                var profile = store.location().profile();
                if (!observerEndpoint.equals(profile.endpoint())) throw denied();
                if (!observerEndpoint.isEmpty()) {
                    String role = input.equals(sources.proof()) ? "native-proof" : "iceberg-warehouse";
                    if (!role.equals(profile.name())
                            || !"us-east-1".equals(profile.region())
                            || !profile.prefix().equals(store.location().baseKey())
                            || !Map.of("path-style-access", "true").equals(profile.options())) throw denied();
                }
                var duration = Duration.ofNanos(flow.remainingNanos());
                var bounds = new VersionedObjectNamespace.Timeouts(duration, duration);
                try (var ns = store.provider().openVersionedNamespace(store.location(), bounds)) {
                    List<ExactObjectRevision> allowed =
                            input.equals(sources.proof())
                                    ? exact.stream().map(o -> o.revision()).toList()
                                    : List.of();
                    ns.observeFreshAllocation(
                            new VersionedObjectNamespace.FreshAllocation(
                                    input.root(),
                                    input.scope(),
                                    input.account(),
                                    input.writer(),
                                    input.observer(),
                                    input.guard()),
                            allowed,
                            current);
                }
            }
            current.run();
            long at;
            if (previousPhysical.isPresent()) at = previousPhysical.getAsLong();
            else {
                var call =
                        client.originalNativePolicy(
                                physical,
                                ManagedFormatIntentCodec.inspectionOperation(physical),
                                deadline);
                var result = mutateOriginal(client, call, deadline, flow);
                if (physicalOnly) return result;
                if (!(result instanceof SourcePublicationAuthorityClient.Known known))
                    return result;
                at = known.receipt().getAppliedRevision();
            }
            if (at <= reservedAt) throw denied();
            String digest =
                    HexFormat.of()
                            .formatHex(
                                    ManagedFormatIntentCodec.inspectionOperation(reservation)
                                            .toByteArray());
            var semantic =
                    new ManagedFormatIntentCodec.PolicyInstall(
                            reservation.administratorCertificateSha256(),
                            reservation.administratorEnrollmentRevision(),
                            reservation.originalPolicy(),
                            reservation.policySha256(),
                            reservation.exclusiveNamespaceSha256(),
                            new ManagedFormatIntentCodec.WitnessFreshAllocation(
                                    digest, at, sources.canonical()));
            return mutateOriginal(
                    client,
                    client.originalNativePolicy(
                            semantic,
                            ManagedFormatIntentCodec.inspectionOperation(semantic),
                            deadline),
                    deadline,
                    flow);
        } catch (UncheckedIOException ex) {
            throw ex.getCause();
        }
    }

    static SourcePublicationAuthorityClient.Mutation mutateOriginal(
            SourcePublicationAuthorityClient client,
            SourcePublicationAuthorityClient.OriginalCall call,
            Instant end,
            MetaCallDeadline flow) {
        var result = client.mutate(call, flow);
        if (result instanceof SourcePublicationAuthorityClient.Known) return result;
        // A lost reply is never a fresh grant. Resolve the identical immutable
        // operation once, under this original deadline, without a second mutation.
        var resolved = client.resolve(call, end, flow);
        return resolved instanceof SourcePublicationAuthorityClient.Known known ? known : result;
    }

    private Store select(String root, String scope) {
        var matches = providers.stream().filter(p -> p.matches(root, scope)).toList();
        if (matches.size() != 1) throw denied();
        return matches.get(0);
    }

    private static SecurityException denied() {
        return new SecurityException(
                "Fresh native proof must match original roles, physical routes and provider"
                        + " witnesses");
    }
}
