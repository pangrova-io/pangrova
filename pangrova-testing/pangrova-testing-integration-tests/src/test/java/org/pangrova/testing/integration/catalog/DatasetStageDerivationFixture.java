package org.pangrova.testing.integration.catalog;

import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.feature.DatasetExternalMediaProofs;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.file.FileSpaceFileResource;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.http.endpoint.InternalAuthFilter;
import org.pangrova.worker.http.endpoint.WorkerExceptionMapper;

import java.io.ByteArrayInputStream;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** MetaServer Stage authorization and Worker retention route over one isolated provider fixture. */
final class DatasetStageDerivationFixture {
    static final String PROFILE = "dataset-media";
    private static final String SECRET = "dataset-stage-retention-test";

    private DatasetStageDerivationFixture() {}

    @FunctionalInterface
    interface Exercise {
        void verify(DatasetExternalMediaProofs proof, DatasetExternalMediaManifest.DeclaredMember source,
                OutputStage output, MetaFileFixture grants) throws Exception;
    }

    @FunctionalInterface
    interface OutputStage {
        DatasetExternalMediaManifest.DeclaredMember write(String name, String content) throws Exception;
    }

    private static StorageProfile profile(S3SdkWireFixture.Session session) {
        return new StorageProfile(PROFILE, StorageType.S3, "fixture-bucket", "",
                session.wire().endpoint(), "us-west-1", Map.of(),
                Map.of(StorageProfile.EXPECTED_BUCKET_OWNER, "123456789012", "path-style-access", "true"));
    }

    static ObjectLocation journal(S3SdkWireFixture.Session session) {
        return new ObjectLocation(profile(session), "fixture/query-journal");
    }

    static int mediaRequestCount(S3SdkWireFixture.Session session) {
        return Math.toIntExact(session.wire().requests().stream()
                .filter(request -> !request.path().startsWith("/fixture-bucket/fixture/query-journal/")).count());
    }

    static void exercise(MetaFileFixture meta, S3SdkWireFixture.Session session, Instant through,
            Exercise action) throws Exception {
        var spaces = meta.spaces();
        var profiles = meta.profiles();
        var profile = profile(session);
        assertThat(profiles.createIfAbsent(profile)).isTrue();
        var stage = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing", true,
                PROFILE, "s3://fixture-bucket/retained-labels", false, "", "lake-owner"), false);
        var revision = profiles.getCurrentRevision(PROFILE).orElseThrow();

        try (var provider = session.provider();
                var worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(provider)),
                        SECRET, event -> {})) {
            var location = new ObjectLocation(profile, "retained-labels");
            var source = retained(session, provider.accessor(profile), location, stage, revision,
                    "source", "raw-labels", through);

            var config = new ResourceConfig().register(worker).register(new InternalAuthFilter(SECRET))
                    .register(WorkerExceptionMapper.class).register(JacksonFeature.class);
            var context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            context.setContextPath("/");
            context.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
            var server = EmbeddedHttpServerFactory.create(0, context);
            server.start();
            try {
                var workerBase = "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server);
                var fileAccess = new FileSpaceAccessService(spaces, profiles, meta.authorization(),
                        new FileSpaceAccessService.FileSpaceAccessContext(PROFILE, Duration.ofMinutes(5),
                                System::currentTimeMillis, () -> List.of(workerBase), new FileGrantAudit(event -> {}),
                                SECRET, meta.subjects()));
                var client = new WorkerFileClient(HttpClient.newBuilder().proxy(ProxySelector.of(null)).build(), SECRET);
                int beforePublication = session.wire().requests().size();
                var derived = new LinkedHashMap<DatasetExternalMediaManifest.DeclaredMember, Integer>();
                action.verify(new DatasetExternalMediaProofs(fileAccess, client), source, (name, content) -> {
                    var member = retained(session, provider.accessor(profile), location, stage, revision,
                            name, content, through);
                    derived.put(member, session.wire().requests().size());
                    return member;
                }, meta);
                var requests = session.wire().requests().stream().skip(beforePublication).toList();
                requireExactProviderReads(requests, source);
                assertThat(derived).isNotEmpty();
                derived.forEach((member, offset) -> requireExactProviderReads(
                        session.wire().requests().stream().skip(offset).toList(), member));
            } finally {
                server.stop();
            }
        }
    }

    private static void requireExactProviderReads(
            List<org.pangrova.testing.testkit.file.S3VersionedMultipartFixture.Request> publication,
            DatasetExternalMediaManifest.DeclaredMember member) {
        var requests = publication.stream()
                .filter(request -> request.path().equals("/fixture-bucket/" + member.object().objectKey()))
                .filter(request -> "HEAD".equals(request.method()) || "GET".equals(request.method())).toList();
        assertThat(requests).extracting(request -> request.method()).contains("HEAD", "GET");
        assertThat(requests).allSatisfy(request -> assertThat(request.query())
                .isEqualTo("versionId=" + member.object().versionId()));
    }

    private static DatasetExternalMediaManifest.DeclaredMember retained(S3SdkWireFixture.Session session,
            org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor, ObjectLocation location,
            org.pangrova.file.api.space.FileSpace stage, org.pangrova.file.api.profile.StorageProfileRevision profile,
            String id, String content, Instant retainedUntil) throws Exception {
        byte[] body = content.getBytes(StandardCharsets.UTF_8);
        var path = id + ".json";
        var version = accessor.put(location, path, new ByteArrayInputStream(body), body.length, "application/json");
        var exact = location.exactRevision(path, version.providerVersion(), body.length);
        session.wire().protectComplianceVersion(exact.objectKey(), exact.versionId(), retainedUntil);
        byte[] replacement = "current is not the frozen original".getBytes(StandardCharsets.UTF_8);
        accessor.put(location, path, new ByteArrayInputStream(replacement), replacement.length, "application/json");
        return new DatasetExternalMediaManifest.DeclaredMember(id, stage.id(), stage.updatedAt(),
                PROFILE, UUID.fromString(profile.incarnationId()), profile.revision(), path, exact,
                Sha256Digests.sha256Hex(body), 0, body.length);
    }
}
