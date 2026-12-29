package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.feature.DatasetExternalMediaProofs;
import org.pangrova.coordinator.feature.DatasetSnapshotReadAssertions;
import org.pangrova.coordinator.file.FileAuthorityTestFixture;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.file.InMemoryStorageProfileRegistry;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.file.FileSpaceFileResource;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.http.endpoint.InternalAuthFilter;
import org.pangrova.worker.http.endpoint.WorkerExceptionMapper;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

import javax.sql.DataSource;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual durable query ownership, retained Stage grant, Worker S3 SDK and bounded read path. */
class DatasetExternalMediaOwnerDeadlineTest {
    private static final String SECRET = "retained-exact-owner-fixture";
    private static final String TENANT = "tenant-a";
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(),
            Map.of("tenant_id", TENANT), Instant.EPOCH);
    private static final String VERSION = "exact-media-v1";
    private static final String KEY = "media.bin";
    private static final byte[] PAYLOAD = {7, 8, 9};
    private static final Instant HORIZON = Instant.parse("2035-01-01T00:00:00Z");

    @Test
    void originalQueryOwnerExpiryCannotAdmitLateWorkerMedia() throws Exception {
        verify(SharedPostgresContainer.migratedDataSource("retained_original_owner_deadline"));
    }

    static void verify(DataSource db) throws Exception {
        var authority = FileAuthorityTestFixture.provision(db);
        var ownerStore = new JdbcExecutionAnchorStore(db);
        var owner = new AtomicReference<ExecutionAnchor>();
        var lateProviderWrites = new AtomicInteger();
        var providerReads = new AtomicInteger();
        var delayed = new AtomicBoolean(true);
        var providerFinished = new CountDownLatch(1);
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        var provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext("/", exchange -> {
            try (exchange) {
                assertThat(exchange.getRequestURI().toString())
                        .isEqualTo("/fixture-bucket/stage/media.bin?versionId=" + VERSION);
                assertThat(exchange.getRequestHeaders().getFirst("x-amz-expected-bucket-owner"))
                        .isEqualTo("123456789012");
                var headers = exchange.getResponseHeaders();
                headers.set("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT");
                headers.set("ETag", "\"original\"");
                headers.set("x-amz-version-id", VERSION);
                headers.set("Content-Length", "3");
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    headers.set("x-amz-object-lock-mode", "COMPLIANCE");
                    headers.set("x-amz-object-lock-retain-until-date", HORIZON.plusSeconds(60).toString());
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                providerReads.incrementAndGet();
                assertThat(exchange.getRequestHeaders().getFirst("Range")).isEqualTo("bytes=0-2");
                if (delayed.get()) {
                    long wait = owner.get().expiresAt().toEpochMilli() - System.currentTimeMillis() + 150;
                    if (wait > 0) {
                        var delay = java.time.Duration.ofMillis(wait);
                        org.awaitility.Awaitility.await().pollDelay(delay).atMost(delay.plusSeconds(5)).until(() -> true);
                    }
                    assertThat(ownerStore.current(owner.get().executionId())).isEmpty();
                    lateProviderWrites.incrementAndGet();
                }
                headers.set("Content-Range", "bytes 0-2/3");
                exchange.sendResponseHeaders(206, 3);
                exchange.getResponseBody().write(PAYLOAD);
            } catch (java.io.IOException cancelled) {
                // The original deadline may close the actual provider transport.
            } finally {
                if ("GET".equals(exchange.getRequestMethod())) providerFinished.countDown();
            }
        });
        provider.start();
        String endpoint = "http://127.0.0.1:" + provider.getAddress().getPort();
        try (var worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(
                new S3ObjectStoreAccessorProvider(AnonymousCredentialsProvider.create()))), SECRET, audit::add)) {
            var config = new ResourceConfig().register(worker).register(new InternalAuthFilter(SECRET))
                    .register(WorkerExceptionMapper.class).register(JacksonFeature.class);
            var context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            context.setContextPath("/");
            context.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
            var http = EmbeddedHttpServerFactory.create(0, context);
            http.start();
            try {
                var profile = new StorageProfile("media", StorageType.S3, "fixture-bucket", "", endpoint,
                        "us-east-1", Map.of(), Map.of("path-style-access", "true",
                                StorageProfile.EXPECTED_BUCKET_OWNER, "123456789012"));
                var stage = new FileSpace(UUID.randomUUID(), FileSpaceType.STAGE, "media", "raw", "landing",
                        true, profile.name(), "s3://fixture-bucket/stage", "", false, "", "alice",
                        Instant.EPOCH, Instant.EPOCH);
                var profiles = new InMemoryStorageProfileRegistry();
                assertThat(profiles.createIfAbsent(profile)).isTrue();
                var revision = profiles.getCurrentRevision(profile.name()).orElseThrow();
                var object = new ObjectLocation(profile, "stage").exactRevision(KEY, VERSION, PAYLOAD.length);
                var declared = new DatasetExternalMediaManifest.DeclaredMember("frame", stage.id(), stage.updatedAt(),
                        profile.name(), UUID.fromString(revision.incarnationId()), revision.revision(), KEY, object,
                        Sha256Digests.sha256Hex(PAYLOAD), 0, PAYLOAD.length);
                var admitted = declared.prove(object, declared.objectSha256(), HORIZON);
                var route = "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(http);
                var fileAccess = new FileSpaceAccessService(new SingleStage(stage), profiles, new MediaRights(),
                        new FileSpaceAccessService.FileSpaceAccessContext("media", Duration.ofMinutes(5),
                                System::currentTimeMillis, () -> List.of(route),
                                new FileGrantAudit(event -> {}), SECRET, authority));
                var client = new WorkerFileClient(
                        HttpClient.newBuilder().proxy(ProxySelector.of(null)).build(), SECRET);
                var access = new DatasetExternalMediaProofs(fileAccess, client);
                var window = new StageObjectRetention.Window(0, 3);
                String manifest = "a".repeat(64);
                String root = "b".repeat(64);
                var anchor = ownerStore.tryAcquireQuery(UUID.randomUUID().toString(), "coordinator",
                        "incarnation", Duration.ofSeconds(12), TENANT).orElseThrow().anchor();
                owner.set(anchor);
                Runnable requireCurrent = () -> {
                    if (!anchor.expiresAt().isAfter(Instant.now())
                            || ownerStore.current(anchor.executionId()).isEmpty()) {
                        throw new IllegalStateException("Original journal owner retired");
                    }
                };
                assertThatThrownBy(() -> DatasetSnapshotReadAssertions.retainedMediaWindow(access, USER, TENANT,
                        declared, admitted, HORIZON, anchor.expiresAt(), window, requireCurrent, manifest, root)).isInstanceOf(RuntimeException.class);
                assertThat(providerFinished.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(providerReads).hasValue(1);
                assertThat(lateProviderWrites).hasValue(1);
                // Old behavior emits FILE_DOWNLOADED after the exact journal owner ceased
                // to be live, because the separate Stage grant remained usable.
                assertThat(audit).noneSatisfy(event ->
                        assertThat(event.eventType()).isEqualTo(AuditEventType.FILE_DOWNLOADED));

                // A fresh owner may read the same retained version. The timed-out response must not
                // populate the cache; a repeat must reauthorize without another provider read.
                delayed.set(false);
                var fresh = ownerStore.tryAcquireQuery(UUID.randomUUID().toString(), "coordinator",
                        "incarnation", Duration.ofSeconds(15), TENANT).orElseThrow().anchor();
                Runnable requireFresh = () -> assertThat(ownerStore.current(fresh.executionId())).isPresent();
                assertThat(DatasetSnapshotReadAssertions.retainedMediaWindow(access, USER, TENANT,
                        declared, admitted, HORIZON, fresh.expiresAt(), window, requireFresh, manifest, root))
                        .isEqualTo(PAYLOAD);
                assertThat(providerReads).hasValue(2);
                assertThat(DatasetSnapshotReadAssertions.retainedMediaWindow(access, USER, TENANT,
                        declared, admitted, HORIZON, fresh.expiresAt(), window, requireFresh, manifest, root))
                        .isEqualTo(PAYLOAD);
                assertThat(providerReads).hasValue(2);
                assertThatThrownBy(() -> DatasetSnapshotReadAssertions.retainedMediaWindow(access, USER, TENANT,
                        declared, admitted, HORIZON, anchor.expiresAt(), window, requireCurrent, manifest, root))
                        .isInstanceOf(RuntimeException.class);
                assertThat(providerReads).hasValue(2);
            } finally {
                http.stop();
            }
        } finally {
            provider.stop(0);
        }
    }

    private record SingleStage(FileSpace stage) implements FileSpaceLookup {
        @Override public Optional<FileSpace> find(UUID id) {
            return Optional.of(stage).filter(value -> value.id().equals(id));
        }
        @Override public Optional<FileSpace> find(FileSpaceType type, String catalog, String schema, String name) {
            return Optional.empty();
        }
    }

    private static final class MediaRights implements FileSpaceAccessControl, StorageProfileAccessControl {
        @Override public void checkCanReadStorageProfile(UserIdentity user, String profileName) {}
        @Override public void checkCanUseStage(UserIdentity user, String catalog, String schema, String name) {}
        @Override public void checkCanReadStage(UserIdentity user, String catalog, String schema, String name) {}
    }
}
