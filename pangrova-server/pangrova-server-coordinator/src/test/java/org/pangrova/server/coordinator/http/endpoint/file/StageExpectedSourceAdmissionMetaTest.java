package org.pangrova.server.coordinator.http.endpoint.file;

import org.pangrova.common.enums.StagePublicationMode;

import jakarta.ws.rs.container.ContainerRequestContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.security.api.tenant.ActiveTenantResolver;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A committed Lance V2 history on Meta, REST admission and polling with a controlled Worker HEAD port. */
class StageExpectedSourceAdmissionMetaTest {
    private static final String TENANT = "tenant";
    private static final UserIdentity ALICE = new UserIdentity("alice", Set.of(),
            Map.of("tenant_id", TENANT), Instant.EPOCH);
    private static final String BACKEND = "b".repeat(64);

    @TempDir
    Path directory;

    @Test
    void publicRequestsUseCurrentLanceAuthorityAndOnlyPositiveHeadCanReject() throws Exception {
        var server = new org.eclipse.jetty.server.Server(0);
        server.start();
        try (var fixture = MetaFileFixture.stage(directory)) {
            fixture.startControlPlane(org.pangrova.transport.http.EmbeddedHttpServerFactory.getPort(server));
            var profiles = fixture.profiles();
            assertThat(profiles.createIfAbsent(new StorageProfile("profile", StorageType.S3, "test-bucket", "incoming",
                    "https://storage.example", "us-east-1", Map.of(), Map.of()))).isTrue();
            var target = MetaFileFixture.stageTarget();
            var stage = fixture.spaces().create(new FileSpaceDefinition(FileSpaceType.STAGE, target.catalog(),
                    target.schema(), "incoming", true, "profile", "s3://test-bucket/incoming",
                    false, "", ALICE.principal()), false);
            var authority = fixture.stageAuthority(BACKEND, StageImportSourceOutcomesMetaTest::fileColumn);
            var jobs = fixture.stageJobs();
            var anchors = fixture.anchors();
            var request = new StageImportRequest(UUID.randomUUID(), stage.id(), target.tableId(),
                    StageSourceSelection.expectedExact(List.of(new StageSourceSelection.Source("a.png", "first", 7L))));
            var observation = new AtomicReference<FileStat>();
            var calls = new AtomicInteger();
            var owned = new AtomicReference<ExecutionAnchor>();
            var ownership = new StageImportJobService.Ownership() {
                @Override public Optional<ExecutionAnchor> acquire(String id) {
                    var existing = owned.get();
                    if (existing != null && existing.executionId().equals(id)) return Optional.of(existing);
                    var anchor = anchors.tryAcquire(id, MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                            Duration.ofSeconds(60));
                    anchor.ifPresent(owned::set);
                    return anchor;
                }

                @Override public boolean release(ExecutionAnchor anchor) {
                    boolean released = anchors.yield(anchor);
                    if (released) owned.compareAndSet(anchor, null);
                    return released;
                }
            };
            var store = fixture.publication();
            try (var service = new StageImportJobService(new StageImportJobService.Dependencies(jobs,
                    store, ownership, authority, (intent, path, actor) -> {
                        calls.incrementAndGet();
                        var value = observation.get();
                        if (value == null) throw new FileStorageException("fixture temporarily unavailable");
                        return value;
                    }, port(StageImportJobService.Preparation.class, "never", null),
                    port(StageImportJobService.ChildWriter.class, "never", null)),
                    1, StagePublicationMode.GOVERNED_CONTENT, null)) {
                assertThat(service.usesSource(store, authority)).isTrue();
                var other = fixture.publication();
                assertThat(service.usesSource(other, authority)).isFalse();
                requireExactAdmission(service, jobs, fixture.tenants(), request, 2,
                        observation, calls, owned);
            }
        } finally {
            server.stop();
        }
    }

    private static void requireExactAdmission(StageImportJobService service, StageImportJobStore jobs,
            ActiveTenantResolver tenants, StageImportRequest request, long expectedBase,
            AtomicReference<FileStat> observation, AtomicInteger calls, AtomicReference<ExecutionAnchor> owned) {
        var resource = new StageImportsResource(service, tenants);
        var mapper = JsonMapperFactory.create();
        var body = mapper.valueToTree(request);
        var context = port(ContainerRequestContext.class, "getProperty", ALICE);
        try (var response = resource.submit(body, context)) {
            assertThat(response.getStatus()).isEqualTo(202);
            assertThat(((StageImportJobService.Status) response.getEntity()).state()).isEqualTo("DISCOVERING");
        }
        assertThat(calls).hasValue(0);
        var job = jobs.find(request.importId(), TENANT, ALICE.principal()).orElseThrow();
        assertThat(job.submission().destination().baseVersion()).isEqualTo(expectedBase);
        assertThat(job.submission().selection()).isEqualTo(request.selection());
        try (var replay = resource.submit(body, context)) {
            assertThat(replay.getStatus()).isEqualTo(202);
        }
        assertThatThrownBy(() -> resource.submit(mapper.valueToTree(new StageImportRequest(
                request.importId(), request.stageId(), request.destinationTableId(),
                StageSourceSelection.discoverCurrent(List.of("a.png")))), context))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(service.pollOnce()).isZero();
        assertThat(calls).hasValue(1);
        assertThat(service.describe(request.importId(), TENANT, ALICE).state()).isEqualTo("DISCOVERING");
        observation.set(new FileStat("a.png", 7, Instant.EPOCH, "tag", "image/png", "current", null, "current"));
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> service.pollOnce() == 1);
        assertThat(calls).hasValue(2);
        var status = service.describe(request.importId(), TENANT, ALICE);
        assertThat(status.state()).isEqualTo("FAILED");
        assertThat(status.failureCode()).isEqualTo("STAGE_SOURCE_VERSION_CHANGED");
        assertThat(status.manifestSha256()).isNull();
        assertThat(status.discoveredSources()).isZero();
        try (var response = resource.describeSources(request.importId().toString(), 0, 1, context)) {
            assertThat(response.getStatus()).isEqualTo(200);
            var page = (StageImportJobService.SourcePage) response.getEntity();
            assertThat(page.sources()).hasSize(1);
            assertThat(page.sources().get(0).discoveryFailureCode())
                    .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED);
            var json = mapper.valueToTree(page);
            assertThat(json.toString()).doesNotContain("\"first\"", "\"current\"", "storage.example");
            assertThat(json.get("sources").get(0).get("discoveryFailureCode").asText())
                    .isEqualTo("STAGE_SOURCE_VERSION_CHANGED");
        }
        assertThat(owned.get()).isNull();
        assertThat(service.pollOnce()).isZero();
        assertThat(calls).hasValue(2);
        try (var replay = resource.submit(body, context)) {
            assertThat(replay.getStatus()).isEqualTo(202);
        }

        requireMissingImmutableVersion(service, resource, request, observation, calls, owned, context);
    }

    private static void requireMissingImmutableVersion(StageImportJobService service, StageImportsResource resource,
            StageImportRequest original, AtomicReference<FileStat> observation, AtomicInteger calls,
            AtomicReference<ExecutionAnchor> owned, ContainerRequestContext context) {
        var mapper = JsonMapperFactory.create();
        var current = StageSourceSelection.discoverCurrent(List.of("a.png", "b.png"));
        var expected = StageSourceSelection.expectedExact(List.of(
                new StageSourceSelection.Source("a.png", "first", 7L),
                new StageSourceSelection.Source("b.png", "other", 1L)));
        for (var selection : List.of(current, expected)) {
            var request = new StageImportRequest(UUID.randomUUID(), original.stageId(),
                    original.destinationTableId(), selection);
            var body = mapper.valueToTree(request);
            try (var response = resource.submit(body, context)) {
                assertThat(response.getStatus()).isEqualTo(202);
            }
            int before = calls.get();
            // Positive ordinary metadata without an immutable version is not a version mismatch.
            observation.set(new FileStat("a.png", 7, Instant.EPOCH, "tag", "image/png", "conditional", null));
            assertThat(service.pollOnce()).isOne();
            assertThat(calls).hasValue(before + 1);
            var status = service.describe(request.importId(), TENANT, ALICE);
            assertThat(status.state()).isEqualTo("FAILED");
            assertThat(status.failureCode()).isEqualTo("STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE");
            assertThat(status.discoveredSources()).isZero();
            assertThat(status.manifestSha256()).isNull();
            try (var response = resource.describeSources(request.importId().toString(), 0, 2, context)) {
                var page = (StageImportJobService.SourcePage) response.getEntity();
                assertThat(page.sources()).hasSize(2);
                assertThat(page.sources().get(0).discoveryFailureCode())
                        .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE);
                assertThat(page.sources().get(0).sourceSha256()).isNull();
                assertThat(page.sources().get(0).sizeBytes()).isNull();
                assertThat(page.sources().get(1).discoveryFailureCode()).isNull();
                assertThat(mapper.valueToTree(page).toString()).doesNotContain("conditional", "storage.example");
            }
            assertThat(owned.get()).isNull();
            assertThat(service.pollOnce()).isZero();
            assertThat(calls).hasValue(before + 1);
            try (var replay = resource.submit(body, context)) {
                assertThat(replay.getStatus()).isEqualTo(202);
            }
            assertThat(service.cancel(request.importId(), TENANT, ALICE)).isEqualTo(status);
        }
    }

    private static <T> T port(Class<T> type, String allowed, Object result) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    if (!method.getName().equals(allowed)) throw new AssertionError("Unexpected " + method.getName());
                    if (type == ContainerRequestContext.class
                            && !AuthenticationFilter.USER_IDENTITY_PROPERTY.equals(args[0])) return null;
                    return result;
                }));
    }
}
