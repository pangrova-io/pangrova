package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.google.protobuf.ByteString;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.ManagedFormatIntentCodec;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.server.bootstrap.*;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;

/**
 * Explicit native qualification entry point for separately deployed administrator and observer
 * processes. Does not start a Coordinator, enroll an actor, sign a release, create a bucket/policy,
 * or write a provider object.
 */
public final class NativeFreshQualificationMain {
    private NativeFreshQualificationMain() {}

    enum Step {
        RESERVE,
        WITNESS_PHYSICAL,
        WITNESS_ALLOCATION,
        INSTALL
    }

    record Artifact(
            String file, String scope, String key, String version, long length, String sha256) {
        SignedArtifact read(int max) throws IOException {
            if (length <= 0 || length > max) throw badInput();
            var ref = new ExactObjectRevision(StorageType.S3, scope, key, version, length);
            byte[] raw = bounded(Path.of(file), max);
            return new SignedArtifact(ByteString.copyFrom(raw), new ObjectRef(ref, sha256));
        }
    }

    record Request(
            int version,
            Step step,
            String deadline,
            String localCertificateSha256,
            String administratorCertificateSha256,
            long administratorEnrollmentRevision,
            String policySha256,
            String exclusiveNamespaceSha256,
            Artifact policy,
            Artifact origin,
            long reservedAt,
            long physicalAt,
            long bytes,
            List<String> dataAliases) {
        Request {
            Objects.requireNonNull(step);
            dataAliases = List.copyOf(dataAliases);
            boolean observer = step == Step.WITNESS_PHYSICAL || step == Step.WITNESS_ALLOCATION;
            if (version != 1
                    || !digest(localCertificateSha256)
                    || !digest(administratorCertificateSha256)
                    || !digest(policySha256)
                    || !digest(exclusiveNamespaceSha256)
                    || administratorEnrollmentRevision <= 0
                    || observer == localCertificateSha256.equals(administratorCertificateSha256)
                    || (observer
                            && (reservedAt <= 0
                                    || reservedAt <= administratorEnrollmentRevision
                                    || bytes <= 0
                                    || bytes > 128L * 1024 * 1024
                                    || dataAliases.isEmpty()
                                    || dataAliases.size() > 8))
                    || (!observer && (reservedAt != 0 || bytes != 0 || !dataAliases.isEmpty()))
                    || (step == Step.WITNESS_ALLOCATION
                            ? physicalAt <= reservedAt
                            : physicalAt != 0)
                    || new HashSet<>(dataAliases).size() != dataAliases.size()
                    || dataAliases.stream().anyMatch(s -> !s.matches("[a-z0-9][a-z0-9-]{0,31}")))
                throw badInput();
            Objects.requireNonNull(policy);
            Objects.requireNonNull(origin);
            if (Instant.parse(deadline).getNano() % 1000 != 0) throw badInput();
        }

        private static boolean digest(String s) {
            return s != null && s.matches("[0-9a-f]{64}") && !s.matches("0+");
        }
    }

    static Request read(Path p) throws IOException {
        return JsonMapperFactory.create()
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .readValue(bounded(p, 16 * 1024), Request.class);
    }

    private static byte[] bounded(Path p, int max) throws IOException {
        if (!p.isAbsolute()
                || !p.equals(p.normalize())
                || !Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) throw badInput();
        try (var stream = Files.newInputStream(p, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = stream.readNBytes(max + 1);
            if (bytes.length == 0 || bytes.length > max) throw badInput();
            return bytes;
        }
    }

    private static IllegalArgumentException badInput() {
        return new IllegalArgumentException(
                "Expected one bounded explicit fresh qualification stage and its original"
                    + " artifacts");
    }

    public static void main(String[] args) throws Exception {
        // Require actual role-specific config. In particular do not fall back to a packaged dev
        // administrator.
        VerifiedRoleDeployment.argument(args, "--config")
                .orElseThrow(NativeFreshQualificationMain::badInput);
        var request =
                read(
                        VerifiedRoleDeployment.argument(args, "--native-fresh-request")
                                .orElseThrow(NativeFreshQualificationMain::badInput));
        var config = ServerConfigurationLoader.load(args, "coordinator.yml");
        var end = Instant.parse(request.deadline());
        // One absolute operator-selected deadline for this exact original call, including any
        // resolution.
        var flow = MetaCallDeadline.start(end, Duration.ofMinutes(5));
        var origin = request.origin().read(64 * 1024);
        var input =
                new PolicyInstall(
                        request.administratorCertificateSha256(),
                        request.administratorEnrollmentRevision(),
                        request.policy().read(8192),
                        request.policySha256(),
                        request.exclusiveNamespaceSha256(),
                        request.step() == Step.INSTALL
                                ? new InitialPolicy(origin)
                                : new ReserveOriginalObservation(origin));
        try (var opened = new MetaClientDeployment(MetaDeploymentSettings.from(config))) {
            opened.client().requireLocalLeafSha256(request.localCertificateSha256());
            var client =
                    opened.rootScope()
                            .resolve(
                                    ByteString.copyFromUtf8(
                                            "system/security-source-publication/v1"),
                                    end)
                            .sourcePublicationAuthority();
            flow.requireLive();
            final SourcePublicationAuthorityClient.Mutation result;
            if (request.step() == Step.INSTALL || request.step() == Step.RESERVE) {
                var op =
                        request.step() == Step.INSTALL
                                ? ManagedFormatIntentCodec.freshInstallOperation(input)
                                : ManagedFormatIntentCodec.inspectionOperation(input);
                result =
                        MetaFreshNativeObserver.mutateOriginal(
                                client, client.originalNativePolicy(input, op, end), end, flow);
            } else {
                var running =
                        VerifiedDatasetDeployment.runningArtifact(NativeFreshQualificationMain.class);
                var iceberg =
                        VerifiedSdkWriteDeployment.coordinator(
                                        OriginalSdkWriter.ICEBERG_112, args, running)
                                .orElseThrow(NativeFreshQualificationMain::badInput);
                var paimon =
                        VerifiedSdkWriteDeployment.coordinator(
                                        OriginalSdkWriter.PAIMON_211, args, running)
                                .orElseThrow(NativeFreshQualificationMain::badInput);
                var routes = new ArrayList<ObjectLocation>();
                routes.add(
                        MetaPrivateObjectRouteSettings.read(
                                config,
                                MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER));
                for (String alias : request.dataAliases())
                    routes.add(
                            MetaPrivateObjectRouteSettings.readNativeFreshObserverData(
                                    config, alias));
                try (var stores = new OpenStores()) {
                    for (var route : routes) stores.add(route);
                    result =
                            new MetaFreshNativeObserver(
                                            client, stores.values, iceberg, paimon, request.bytes())
                                    .observe(
                                            input,
                                            request.reservedAt(),
                                            request.physicalAt() == 0
                                                    ? OptionalLong.empty()
                                                    : OptionalLong.of(request.physicalAt()),
                                            end,
                                            flow,
                                            request.step() == Step.WITNESS_PHYSICAL);
                }
            }
            if (!(result instanceof SourcePublicationAuthorityClient.Known k)
                    || k.receipt().getAppliedRevision() <= 0)
                throw new IllegalStateException(
                        "Qualification operation was not confirmed. Keep its original identity; do"
                            + " not start a replacement.");
            System.out.println(request.step() + " revision=" + k.receipt().getAppliedRevision());
        }
    }

    static final class OpenStores implements AutoCloseable {
        private final List<MetaFreshNativeObserver.Store> values = new ArrayList<>();
        private final Deque<S3ObjectStoreAccessorProvider> owned = new ArrayDeque<>();

        void add(ObjectLocation route) {
            if (route.profile().type() != StorageType.S3) throw badInput();
            var p = S3ObjectStoreAccessorProvider.explicit(route.profile());
            owned.push(p);
            values.add(new MetaFreshNativeObserver.Store(route, p));
        }

        @Override
        public void close() {
            RuntimeException first = null;
            while (!owned.isEmpty())
                try {
                    owned.pop().close();
                } catch (RuntimeException e) {
                    if (first == null) first = e;
                    else first.addSuppressed(e);
                }
            if (first != null) throw first;
        }
    }
}
