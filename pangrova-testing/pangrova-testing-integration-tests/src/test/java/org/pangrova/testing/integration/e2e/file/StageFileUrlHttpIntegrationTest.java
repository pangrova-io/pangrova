package org.pangrova.testing.integration.e2e.file;

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.access.FileUrlService;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.space.FileSpaceLayout;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.AuthenticationResult;
import org.pangrova.security.api.authentication.Authenticator;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.file.FileSpaceFilesResource;
import org.pangrova.server.coordinator.http.endpoint.file.StageFileUrlService;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.file.FileSpaceFileResource;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.http.endpoint.InternalAuthFilter;
import org.pangrova.worker.http.endpoint.WorkerExceptionMapper;

import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual HTTP authentication, durable RBAC, Stage identity and Worker byte transfer. */
@E2ETest
class StageFileUrlHttpIntegrationTest {
    private final AtomicReference<Barrier> nextRead = new AtomicReference<>();
    private MetaFileFixture meta;
    private static final String SECRET = "stage-url-integration-secret";
    private static final HttpClient CLIENT = HttpClient.newBuilder().proxy(ProxySelector.of(null))
            .connectTimeout(Duration.ofSeconds(10)).build();
    @TempDir
    Path root;
    private FileSpaceRegistry spaces;
    private FileSpace stage;
    private Server coordinator;
    private Server worker;
    private AuthenticationManager authentication;
    private ObjectStoreAccessorFactory accessors;
    private URI base;
    private StorageProfile profile;

    @BeforeEach
    void setup() throws Exception {
        meta = MetaFileFixture.spaces(root);
        root = Files.createDirectory(root.resolve("files"));
        spaces = meta.spaces();
        var profiles = meta.profiles();
        accessors = ObjectStoreAccessorFactory.discover();
        worker = start(new ResourceConfig().register(new FileSpaceFileResource(accessors, SECRET, event -> {}))
                .register(new InternalAuthFilter(SECRET)).register(WorkerExceptionMapper.class));
        var context = FileSpaceAccessService.FileSpaceAccessContext.of("local",
                () -> List.of(base(worker).toString()), new FileGrantAudit(event -> {}), SECRET,
                new QueuedAuthority(meta.subjects(), nextRead));
        var access = new FileSpaceAccessService(spaces, profiles, meta.authorization(), context);
        authentication = new AuthenticationManager(List.of(new TestAuthenticator()));
        coordinator = start(new ResourceConfig().register(new FileSpaceFilesResource(access,
                new FileUrlService(access, new WorkerFileClient(CLIENT, SECRET)),
                new StageFileUrlService(access)))
                .register(new AuthenticationFilter(authentication, SECRET))
                .register(CoordinatorExceptionMapper.class));
        base = base(coordinator);
        meta.startControlPlane(base.getPort());
        profile = new StorageProfile("local", StorageType.LOCAL, root.toString(), "", "", "", Map.of(), Map.of());
        assertThat(profiles.createIfAbsent(profile)).isTrue();
        stage = spaces.create(definition("landing", false), false);
        grant("landing", Privilege.READ_STAGE);
    }

    @AfterEach
    void stop() throws Exception {
        try (var fixture = meta; var stores = accessors; var auth = authentication) {
            try {
                if (coordinator != null) coordinator.stop();
            } finally {
                if (worker != null) worker.stop();
            }
        }
    }

    @Test
    void stableLinkReadsWorkerBytesAndPreservesRangeAndConditionalRequests() throws Exception {
        put(stage, "images/测试 a+b.txt", "0123456789");
        URI link = build("landing", "images/测试 a+b.txt");
        assertThat(link.toString()).contains(stage.id().toString()).doesNotContain("signature", "descriptor");
        var redirect = get(link, "alice");
        assertThat(redirect.statusCode()).isEqualTo(307);
        assertThat(redirect.body()).isEmpty();
        assertThat(redirect.headers().firstValue("Cache-Control")).contains("no-store");
        assertThat(redirect.headers().firstValue("Referrer-Policy")).contains("no-referrer");
        URI transfer = URI.create(redirect.headers().firstValue("Location").orElseThrow());
        var range = CLIENT.send(HttpRequest.newBuilder(transfer).header("Range", "bytes=2-5").GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(range.statusCode()).isEqualTo(206);
        assertThat(range.body()).isEqualTo("2345");
        var stale = CLIENT.send(HttpRequest.newBuilder(transfer).header("If-Match", "\"stale\"").GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(stale.statusCode()).isEqualTo(412);
        var head = CLIENT.send(HttpRequest.newBuilder(link).header("Authorization", "Bearer alice-token")
                .method("HEAD", HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(head.statusCode()).isEqualTo(307);
        assertThat(head.body()).isEmpty();
    }

    @Test
    void authenticationAndRevocationAreCheckedEveryTime() throws Exception {
        URI link = build("landing", "a.txt");
        assertThat(get(link, null).statusCode()).isEqualTo(401);
        assertThat(get(link, "bob").statusCode()).isEqualTo(403);
        var internal = CLIENT.send(HttpRequest.newBuilder(link).header("Authorization", "Bearer " + SECRET)
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(internal.statusCode()).isEqualTo(403);
        assertThat(get(link, "alice").statusCode()).isEqualTo(307);
        meta.change(false, "STAGE", "landing", "reader", "READ_STAGE");
        assertThat(get(link, "alice").statusCode()).isEqualTo(403);
        assertThat(post("landing", "a.txt", "alice").statusCode()).isEqualTo(403);
    }

    @Test
    void renamedStageRetainsItsLinkAndDropNeverRebindsToSameName() throws Exception {
        put(stage, "a.txt", "original");
        URI link = build("landing", "a.txt");
        var renamed = spaces.rename(FileSpaceType.STAGE, "media", "raw", "landing", "renamed");
        assertThat(renamed.id()).isEqualTo(stage.id());
        assertThat(spaces.find(stage.id())).contains(renamed);
        assertThat(download(link)).isEqualTo("original");
        var replacement = spaces.create(definition("landing", false), false);
        assertThat(post("landing", "a.txt", "alice").statusCode()).isEqualTo(403);
        grant("landing", Privilege.READ_STAGE);
        put(replacement, "a.txt", "replacement");
        assertThat(download(link)).isEqualTo("original");
        assertThat(download(build("landing", "a.txt"))).isEqualTo("replacement");
        meta.change(false, "STAGE", "renamed", "reader", "READ_STAGE");
        assertThat(get(link, "alice").statusCode()).isEqualTo(403);
        assertThat(download(build("landing", "a.txt"))).isEqualTo("replacement");
        grant("renamed", Privilege.READ_STAGE);
        assertThat(download(link)).isEqualTo("original");
        spaces.drop(FileSpaceType.STAGE, "media", "raw", "renamed", false);
        assertThat(spaces.find(stage.id())).isEmpty();
        assertThat(get(link, "alice").statusCode()).isEqualTo(404);
        assertThat(download(build("landing", "a.txt"))).isEqualTo("replacement");
    }

    @Test
    void externalStageNeedsUsageAndVolumeIdsCannotEnterStageRoute() throws Exception {
        FileSpace external = spaces.create(definition("external", true), false);
        grant("external", Privilege.USAGE_STAGE);
        Files.createDirectories(root.resolve("external"));
        Files.writeString(root.resolve("external/a.txt"), "external bytes");
        assertThat(download(build("external", "a.txt"))).isEqualTo("external bytes");
        meta.change(false, "STAGE", "external", "reader", "USAGE_STAGE");
        grant("external", Privilege.READ_STAGE);
        assertThat(post("external", "a.txt", "alice").statusCode()).isEqualTo(403);
        assertThat(get(base.resolve("v1/stage-files/" + external.id() + "?path=a.txt"), "alice")
                .statusCode()).isEqualTo(403);
        var volume = spaces.create(new FileSpaceDefinition(FileSpaceType.VOLUME, "media", "raw", "volume",
                false, "local", "", false, "", "alice"), false);
        assertThat(get(base.resolve("v1/stage-files/" + volume.id() + "?path=a.txt"), "alice")
                .statusCode()).isEqualTo(404);
    }

    @Test
    void realGrantsCannotResumeAnotherSubjectsOrRecreatedNamespacesMultipartSession() throws Exception {
        spaces.create(definition("external", true), false);
        for (var role : List.of("reader", "second-reader")) {
            meta.change(true, "STAGE", "external", role, "USAGE_STAGE", "READ_STAGE", "WRITE_STAGE");
        }
        var original = accessGrant("external", "alice", "write");
        var mapper = JsonMapperFactory.create();
        URI endpoint = base(worker).resolve("v1/file-space/");
        var began = workerPost(endpoint.resolve("multipart/begin"),
                new FileSpaceFileResource.BeginMultipartRequest(original.descriptor(), original.signature(), null));
        assertThat(began.statusCode()).as(began.body()).isEqualTo(200);
        var session = mapper.readValue(began.body(), FileSpaceFileResource.MultipartSession.class);
        var denied = multipartPart(endpoint, accessGrant("external", "bob", "write"), session.uploadId());
        assertThat(denied.statusCode()).as(denied.body()).isEqualTo(409);
        spaces.rename(FileSpaceType.STAGE, "media", "raw", "external", "renamed_upload");
        var renewed = accessGrant("renamed_upload", "alice", "write");
        var resumed = multipartPart(endpoint, renewed, session.uploadId());
        assertThat(resumed.statusCode()).as(resumed.body()).isEqualTo(200);
        var part = mapper.readValue(resumed.body(), org.pangrova.filesystem.api.object.UploadedPart.class);
        spaces.drop(FileSpaceType.STAGE, "media", "raw", "renamed_upload", false);
        spaces.create(definition("external", true), false);
        assertThat(post("external", "scoped.bin", "alice").statusCode()).isEqualTo(403);
        meta.change(true, "STAGE", "external", "reader", "USAGE_STAGE", "READ_STAGE", "WRITE_STAGE");
        var replacement = multipartPart(endpoint, accessGrant("external", "alice", "write"), session.uploadId());
        assertThat(replacement.statusCode()).as(replacement.body()).isEqualTo(409);
        // A previously issued bearer ticket retains its original bounded lifetime.
        var completed = workerPost(endpoint.resolve("multipart/complete"),
                new FileSpaceFileResource.CompleteMultipartRequest(original.descriptor(), original.signature(),
                        session.uploadId(), List.of(new FileSpaceFileResource.MultipartPart(
                                part.partNumber(), part.etag(), part.size()))));
        assertThat(completed.statusCode()).as(completed.body()).isEqualTo(200);
        var read = accessGrant("external", "alice", "read");
        var bytes = CLIENT.send(HttpRequest.newBuilder(URI.create(endpoint + "object?descriptor="
                        + read.descriptor() + "&signature=" + read.signature())).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(bytes.statusCode()).as(bytes.body()).isEqualTo(200);
        assertThat(bytes.body()).isEqualTo("verified bytes");
    }

    private FileAccessGrant accessGrant(String name, String user, String operation)
            throws Exception {
        var body = new FileSpaceFilesResource.AccessRequest("scoped.bin", operation);
        var response = CLIENT.send(HttpRequest.newBuilder(base.resolve("v1/stages/media/raw/" + name + "/files/access"))
                .header("Content-Type", "application/json").header("Authorization", "Bearer " + user + "-token")
                .POST(HttpRequest.BodyPublishers.ofString(JsonMapperFactory.create().writeValueAsString(body))).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return JsonMapperFactory.create().readValue(response.body(), FileAccessGrant.class);
    }

    private HttpResponse<String> multipartPart(URI endpoint, FileAccessGrant grant,
            String uploadId) throws Exception {
        return CLIENT.send(HttpRequest.newBuilder(URI.create(endpoint + "multipart/part?descriptor="
                        + grant.descriptor() + "&signature=" + grant.signature() + "&uploadId=" + uploadId
                        + "&partNumber=1"))
                .header("Content-Type", "application/octet-stream")
                .PUT(HttpRequest.BodyPublishers.ofString("verified bytes")).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> workerPost(URI endpoint, Object body) throws Exception {
        return CLIENT.send(HttpRequest.newBuilder(endpoint).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JsonMapperFactory.create().writeValueAsString(body))).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void unsafePathsAreRejectedBeforeRedirect() throws Exception {
        for (String path : List.of("", "../secret", "a/../secret", "a\\secret", "%2e%2e/secret")) {
            assertThat(post("landing", path, "alice").statusCode()).isEqualTo(400);
        }
        assertThat(get(base.resolve("v1/stage-files/" + stage.id() + "?path=../secret"), "alice")
                .statusCode()).isEqualTo(400);
    }

    @Test
    void concurrentRevocationCompletesBeforeQueuedLinkCanIssueTicket() throws Exception {
        URI link = build("landing", "a.txt");
        var request = HttpRequest.newBuilder(link).header("Authorization", "Bearer alice-token").GET().build();
        requireRevocation(request, () -> meta.change(false, "STAGE", "landing", "reader", "READ_STAGE"));
    }

    @Test
    void ordinaryFileTicketsWaitForTenantRevocationAndDoNotUseOldAuthenticationClaims() throws Exception {
        URI link = build("landing", "scoped.bin");
        var body = JsonMapperFactory.create().writeValueAsString(
                new FileSpaceFilesResource.AccessRequest("scoped.bin", "read"));
        var request = HttpRequest.newBuilder(base.resolve("v1/stages/media/raw/landing/files/access"))
                .header("Content-Type", "application/json").header("Authorization", "Bearer alice-token")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        grant("landing", Privilege.USAGE_STAGE);
        assertThat(CLIENT.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
        requireRevocation(request, () -> meta.change(false, "TENANT", "alice", "reader", "MEMBER"));
        assertThat(get(link, "alice").statusCode()).isEqualTo(403);
    }

    @FunctionalInterface
    private interface Revoke {
        void commit() throws Exception;
    }

    private void requireRevocation(HttpRequest request, Revoke mutation) throws Exception {
        var queued = new Barrier();
        assertThat(nextRead.compareAndSet(null, queued)).isTrue();
        var pending = CLIENT.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        try {
            assertThat(queued.entered.await(4, TimeUnit.SECONDS)).isTrue();
            mutation.commit();
            assertThat(pending.isDone()).isFalse();
        } finally {
            queued.issued.countDown();
        }
        assertThat(pending.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(403);
    }

    private static final class Barrier {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch issued = new CountDownLatch(1);

        void awaitCommit() {
            entered.countDown();
            try {
                if (!issued.await(30, TimeUnit.SECONDS)) throw new AssertionError("Revocation not completed");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        }
    }

    /** Pause one already authenticated HTTP request immediately before selecting its real Meta authority. */
    private record QueuedAuthority(FileSpaceAuthority delegate, AtomicReference<Barrier> next)
            implements FileSpaceAuthority {
        @Override public <T> T read(Supplier<T> operation) {
            var queued = next.getAndSet(null);
            if (queued != null) queued.awaitCommit();
            return delegate.read(operation);
        }

        @Override public UserIdentity resolve(UserIdentity authenticated, FileSpace space) {
            return delegate.resolve(authenticated, space);
        }

        @Override public void requireCurrentSubject(UserIdentity subject, FileSpace space) {
            delegate.requireCurrentSubject(subject, space);
        }
    }

    private void grant(String name, Privilege privilege) throws Exception {
        meta.change(true, "STAGE", name, "reader", privilege.name());
    }

    private FileSpaceDefinition definition(String name, boolean external) {
        return new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", name, external,
                "local", external ? root.resolve("external").toUri().toString() : "", false, "", "alice");
    }

    private void put(FileSpace space, String path, String bytes) throws Exception {
        Path file = root.resolve(FileSpaceLayout.managedKey(space, profile)).resolve(path);
        Files.createDirectories(file.getParent());
        Files.writeString(file, bytes);
    }

    private URI build(String name, String path) throws Exception {
        var response = post(name, path, "alice");
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return URI.create(JsonMapperFactory.create().readTree(response.body()).get("url").asText());
    }

    private HttpResponse<String> post(String name, String path, String user) throws Exception {
        return CLIENT.send(HttpRequest.newBuilder(base.resolve("v1/stages/media/raw/" + name + "/files/stage-url"))
                .header("Content-Type", "application/json").header("Authorization", "Bearer " + user + "-token")
                .POST(HttpRequest.BodyPublishers.ofString(JsonMapperFactory.create()
                        .writeValueAsString(new FileSpaceFilesResource.StageUrlRequest(path)))).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> get(URI uri, String user) throws Exception {
        var request = HttpRequest.newBuilder(uri).GET();
        if (user != null) request.header("Authorization", "Bearer " + user + "-token");
        return CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String download(URI link) throws Exception {
        var redirect = get(link, "alice");
        assertThat(redirect.statusCode()).as(redirect.body()).isEqualTo(307);
        var response = get(URI.create(redirect.headers().firstValue("Location").orElseThrow()), null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return response.body();
    }

    private static Server start(ResourceConfig resources) throws Exception {
        resources.register(JacksonFeature.class);
        var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(new ServletContainer(resources)), "/*");
        var server = EmbeddedHttpServerFactory.create(0, handler);
        server.start();
        return server;
    }

    private static URI base(Server server) {
        return URI.create("http://localhost:" + EmbeddedHttpServerFactory.getPort(server) + "/");
    }

    /** Deterministic identity provider; the production filter and durable authorization remain under test. */
    private static final class TestAuthenticator implements Authenticator {
        @Override public String getName() { return "test-identities"; }
        @Override public void init(Map<String, String> config) { }
        @Override public boolean supports(AuthenticationRequest request) { return true; }
        @Override public boolean isHealthy() { return true; }
        @Override public void close() { }
        @Override public AuthenticationResult authenticate(AuthenticationRequest request) {
            for (String name : List.of("alice", "bob")) {
                if ((name + "-token").equals(request.token())) {
                    return AuthenticationResult.success(new UserIdentity(name, Set.of(), Map.of(), Instant.EPOCH));
                }
            }
            return AuthenticationResult.failure("Unknown test credential");
        }
    }
}
