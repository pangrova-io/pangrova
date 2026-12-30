package org.pangrova.server.coordinator.http.endpoint.file;

import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.common.enums.StagePublicationMode;

import jakarta.ws.rs.container.ContainerRequestContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import java.nio.file.Path;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportSourceOutcomesMetaTest {
    private static final String BACKEND = "b".repeat(64);
    private static final String TENANT = "tenant";
    private static final UserIdentity ALICE = user("alice");
    private static final UserIdentity BOB = user("bob");
    @TempDir Path directory;
    private final org.eclipse.jetty.server.Server server = new org.eclipse.jetty.server.Server(0);
    private MetaFileFixture meta;

    @BeforeEach
    void start() throws Exception {
        server.start();
        meta = MetaFileFixture.stage(directory);
        meta.startControlPlane(org.pangrova.transport.http.EmbeddedHttpServerFactory.getPort(server));
    }

    @AfterEach
    void stop() throws Exception {
        try {
            if (meta != null) meta.close();
        } finally {
            server.stop();
        }
    }

    @Test
    void sourcePageUsesCurrentAuthorityAndNeverEntersExecutionOrPayloadRoutes() throws Exception {
        var fixture = new Fixture(meta);
        try (var service = fixture.service()) {
            var resource = new StageImportsResource(service, fixture.meta.tenants());
            String id = fixture.submission.importId().toString();
            try (var response = resource.describeSources(id, 0, 1, context(ALICE))) {
                assertThat(response.getStatus()).isEqualTo(200);
                assertThat(response.getHeaderString("Cache-Control")).isEqualTo("no-store");
                StageImportJobService.SourcePage page = (StageImportJobService.SourcePage) response.getEntity();
                assertThat(page.sources()).containsExactly(new StageImportJobStore.SourceObservation(
                        0, fixture.source.relativePath(), StoredStageSourcePhase.DISCOVERED,
                        fixture.source.sha256(), fixture.source.sizeBytes(), null, null, null));
                var request = new org.pangrova.common.client.stage.StageImportRequest(
                        fixture.submission.importId(), fixture.submission.stageId(),
                        UUID.fromString(fixture.submission.destination().tableId()), fixture.submission.selection());
                assertThat(page.status().requestSha256()).isEqualTo(request.requestSha256());
                try (var status = resource.describe(id, context(ALICE))) {
                    assertThat(status.getStatus()).isEqualTo(200);
                    assertThat(((StageImportJobService.Status) status.getEntity()).requestSha256())
                            .isEqualTo(request.requestSha256());
                }
                assertThatThrownBy(() -> resource.describe(id, context(BOB)))
                        .isInstanceOf(AccessDeniedException.class);
                var mapper = JsonMapperFactory.create();
                String json = mapper.writeValueAsString(page);
                var observed = mapper.readTree(json).get("sources").get(0);
                assertThat(observed.has("discoveryFailureCode")).isTrue();
                assertThat(observed.get("discoveryFailureCode").isNull()).isTrue();
                assertThat(json).doesNotContain("provider-version", "opaque-tag", "managedBackend",
                        "governedFileUri", "nonce", "credentials", "storage.example");
            }
            var retirement = JsonMapperFactory.create().createObjectNode()
                    .put("manifestSha256", "a".repeat(64)).put("sourceSha256", fixture.source.sha256());
            assertThatThrownBy(() -> resource.retireDisplaced(id, retirement, context(ALICE)))
                    .isInstanceOf(AuthorizationDeniedException.class);
            retirement.put("versionId", "caller-selected");
            assertThatThrownBy(() -> resource.retireDisplaced(id, retirement, context(ALICE)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> resource.describeSources(id, 0, 1, context(BOB)))
                    .isInstanceOf(AccessDeniedException.class);
            fixture.changeRead(false);
            assertThatThrownBy(() -> resource.describeSources(id, 1, 1, context(ALICE)))
                    .isInstanceOf(AccessDeniedException.class);
            fixture.changeRead(true);
            fixture.membership(false);
            assertThatThrownBy(() -> resource.describeSources(id, 0, 1, context(ALICE)))
                    .isInstanceOf(AuthorizationDeniedException.class);
            fixture.membership(true);
            // An independently recreated Stage cannot resolve the exact submitted Stage incarnation.
            fixture.spaces.drop(FileSpaceType.STAGE, "lake", "raw", "incoming", false);
            fixture.spaces.create(definition(), false);
            assertThatThrownBy(() -> resource.describeSources(id, 1, 1, context(ALICE)))
                    .isInstanceOf(AccessDeniedException.class);
        }
    }

    @Test
    void currentAuthorizedStageRedemptionProjectsCanonicalRootAndLiteralSourcePath() throws Exception {
        var fixture = new Fixture(meta);
        var anchors = meta.anchors();
        var owner = anchors.tryAcquire(fixture.submission.executionId(), MetaFileFixture.OWNER,
                MetaFileFixture.INCARNATION, Duration.ofSeconds(60)).orElseThrow();
        fixture.jobs.discover(fixture.submission.importId(),
                new StageImportManifest.Source("b.pdf", "second-version", "second-tag", 3), owner);
        var manifest = fixture.jobs.sealDiscovery(fixture.submission.importId(), owner).manifest().orElseThrow();
        var resolved = fixture.authority.resolveStage(manifest, ALICE);
        var source = manifest.requireSource(fixture.source.sha256());
        var location = fixture.authority.sourceLocation(resolved, source);
        assertThat(location.baseKey()).isEqualTo("incoming");
        assertThat(location.key(source.relativePath())).isEqualTo("incoming/a source.png");
        var wire = StageImportSourceResource.wireSource(location, source);
        var profile = StageImportSourceResource.wireProfile(resolved.profile());
        var mapper = JsonMapperFactory.create();
        String sourceJson = mapper.writeValueAsString(wire);
        assertThat(mapper.readValue(sourceJson, StageImportSourceHttp.Source.class)).isEqualTo(wire);
        assertThat(sourceJson).doesNotContain("canonicalSourceUrl", "s3://", "credentials");
        assertThat(wire.baseKey()).isEqualTo("incoming");
        assertThat(wire.relativePath()).isEqualTo("a source.png");
        assertThat(profile.addressingMode()).isEqualTo(StorageAddressingMode.VIRTUAL_HOSTED);
        String profileJson = mapper.writeValueAsString(profile);
        assertThat(mapper.readValue(profileJson, StageImportSourceHttp.Profile.class)).isEqualTo(profile);
        assertThat(profileJson).doesNotContain("pathStyleAccess", "credentials");
        fixture.changeRead(false);
        assertThatThrownBy(() -> fixture.authority.resolveStage(manifest, ALICE))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(anchors.yield(owner)).isTrue();
    }

    @Test
    void discoverySkipsRevokedHeadAndResumesItsOriginalRootAcrossOwners() throws Exception {
        var fixture = new Fixture(meta);
        var anchors = meta.anchors();
        var submission = fixture.submission;
        var id = submission.importId();
        var first = acquireDiscovery(anchors, submission, "first");
        String original = fixture.source.sha256();
        try (var service = fixture.service(discoveryOwnership(anchors, first), (request, path, actor) -> {
            assertThat(path).isEqualTo("b.pdf");
            fixture.membership(false);
            return new FileStat(path, 7, Instant.EPOCH, "uncertain", "application/pdf", "denied-v1", null, "denied-v1");
        })) {
            assertThat(service.pollOnce()).isZero();
            assertThatThrownBy(() -> fixture.jobs.owned(id, first)).isInstanceOf(AccessDeniedException.class);
            var resource = new StageImportsResource(service, fixture.meta.tenants());
            assertThatThrownBy(() -> resource.describeSources(id.toString(), 1, 1, context(ALICE)))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
        assertThat(anchors.yield(first)).isTrue();
        fixture.membership(true);
        var durable = fixture.jobs.find(id, TENANT, ALICE.principal()).orElseThrow();
        assertThat(durable.discovered()).containsExactly(fixture.source);
        assertThat(durable.manifest()).isEmpty();
        var resumed = acquireDiscovery(anchors, submission, "resumed");
        assertThat(resumed.fencingToken()).isGreaterThan(first.fencingToken());
        assertThatThrownBy(() -> fixture.jobs.owned(id, first)).isInstanceOf(AccessDeniedException.class);
        var count = new java.util.concurrent.atomic.AtomicInteger();
        try (var service = fixture.service(discoveryOwnership(anchors, resumed), (request, path, actor) -> {
            assertThat(path).isEqualTo("b.pdf");
            count.incrementAndGet();
            return new FileStat(path, 8, Instant.EPOCH, "current", "application/pdf", "admitted-v2", null, "admitted-v2");
        })) {
            assertThat(service.pollOnce()).isOne();
            assertThat(service.pollOnce()).isOne();
            var resource = new StageImportsResource(service, fixture.meta.tenants());
            var manifest = fixture.jobs.find(id, TENANT, ALICE.principal()).orElseThrow().manifest().orElseThrow();
            try (var response = resource.describeSources(id.toString(), 0, 1, context(ALICE))) {
                var page = (StageImportJobService.SourcePage) response.getEntity();
                assertThat(page.sources()).singleElement().satisfies(entry -> assertThat(entry.sourceSha256())
                        .isEqualTo(original));
            }
            try (var response = resource.describeSources(id.toString(), 1, 1, context(ALICE));
                    var replay = resource.describeSources(id.toString(), 1, 1, context(ALICE))) {
                assertThat(response.getEntity()).isEqualTo(replay.getEntity());
                assertThat(response.getEntity().toString()).doesNotContain("denied-v1", "admitted-v2");
            }
            assertThat(manifest.requireSource(original)).isEqualTo(fixture.source);
            assertThat(manifest.sources()).anyMatch(source -> "admitted-v2".equals(source.immutableVersion()));
            assertThat(fixture.jobs.sealDiscovery(id, resumed).manifest()).contains(manifest);
            assertThat(count.get()).isOne();
        }
        assertThat(anchors.yield(resumed)).isTrue();
    }

    @Test
    void oneSourceDiscoveryDoesNotDecodeItsEntirePreviousRosterAcrossOwners() throws Exception {
        var paths = new java.util.ArrayList<String>();
        paths.add("a source.png");
        java.util.stream.IntStream.range(0, 32).mapToObj(index ->
                "page-%02d.png".formatted(index)).forEach(paths::add);
        paths.add("\uE000.png");
        paths.add("\uD83D\uDE00.png");
        var fixture = new Fixture(meta, paths);
        var anchors = meta.anchors();
        var expected = fixture.submission.relativePaths();
        var observed = new java.util.ArrayList<String>();
        var first = acquireDiscovery(anchors, fixture.submission, "first-discovery");
        long before = meta.rosterReads();
        advanceOriginalDiscovery(fixture, anchors, first, observed, 16);
        assertThat(anchors.yield(first)).isTrue();
        var second = acquireDiscovery(anchors, fixture.submission, "second-discovery");
        advanceOriginalDiscovery(fixture, anchors, second, observed, expected.size() - 1 - 16);
        assertThat(observed).containsExactlyElementsOf(expected.subList(1, expected.size()));
        // No previous HEAD receipts cross the owner RPC during single-source checkpoints.
        assertThat(meta.rosterReads() - before).isZero();
        try (var service = fixture.service(discoveryOwnership(anchors, second),
                (request, path, actor) -> { throw new AssertionError("Already discovered source was read twice"); })) {
            assertThat(service.pollOnce()).isOne();
        }
        assertThat(meta.rosterReads() - before).isEqualTo(2);
        var manifest = fixture.jobs.find(fixture.submission.importId(), TENANT, ALICE.principal())
                .orElseThrow().manifest().orElseThrow();
        assertThat(manifest.sources()).extracting(StageImportManifest.Source::relativePath)
                .containsExactlyElementsOf(expected);
        assertThat(manifest.requireSource(fixture.source.sha256())).isEqualTo(fixture.source);
        assertThat(anchors.yield(second)).isTrue();
    }

    private static void advanceOriginalDiscovery(Fixture fixture, ExecutionAnchorStore anchors,
            ExecutionAnchor owner, List<String> observed, int count) {
        try (var service = fixture.service(discoveryOwnership(anchors, owner), (request, path, actor) -> {
            observed.add(path);
            return new FileStat(path, 8, Instant.EPOCH, "current", "image/png", "version-v1", null, "version-v1");
        })) {
            for (int index = 0; index < count; index++) assertThat(service.pollOnce()).isOne();
        }
    }

    private static ExecutionAnchor acquireDiscovery(ExecutionAnchorStore anchors,
            StageImportJobStore.Submission submission, String coordinator) {
        return anchors.tryAcquire(submission.executionId(), MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                        Duration.ofSeconds(60))
                .orElseThrow(() -> new AssertionError("Cannot acquire " + coordinator));
    }

    private static StageImportJobService.Ownership discoveryOwnership(ExecutionAnchorStore anchors,
            ExecutionAnchor anchor) {
        return new StageImportJobService.Ownership() {
            @Override
            public Optional<ExecutionAnchor> acquire(String executionId) {
                assertThat(executionId).isEqualTo(anchor.executionId());
                return Optional.of(anchor);
            }

            @Override
            public boolean release(ExecutionAnchor owner) {
                return anchors.yield(owner);
            }
        };
    }

    @Test
    void publicIntakeSealsOnlyItsCompleteExactOwnerSelection() throws Exception {
        var fixture = new Fixture(meta);
        try (var service = fixture.service()) {
            var resource = new StageImportsResource(service, fixture.meta.tenants());
            var config = new org.glassfish.jersey.server.ResourceConfig().register(resource)
                    .register((jakarta.ws.rs.container.ContainerRequestFilter) request -> {
                        String actor = request.getHeaderString("Fixture-Actor");
                        if (actor != null) {
                            request.setProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY,
                                    "bob".equals(actor) ? BOB : ALICE);
                        }
                    }).register(org.glassfish.jersey.jackson.JacksonFeature.class)
                    .register(org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper.class);
            var handler = new org.eclipse.jetty.servlet.ServletContextHandler(
                    org.eclipse.jetty.servlet.ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
            handler.addServlet(new org.eclipse.jetty.servlet.ServletHolder(
                    new org.glassfish.jersey.servlet.ServletContainer(config)), "/*");
            var endpoint = org.pangrova.transport.http.EmbeddedHttpServerFactory.create(0, handler);
            endpoint.start();
            try {
                String base = "http://127.0.0.1:"
                        + org.pangrova.transport.http.EmbeddedHttpServerFactory.getPort(endpoint) + "/v1/stage-imports/";
                verifyStageHttpIntake(base, fixture);
            } finally {
                endpoint.stop();
            }
        }
    }

    private static void verifyStageHttpIntake(String base, Fixture fixture) throws Exception {
        var paths = java.util.stream.IntStream.range(0, 129)
                .mapToObj(i -> String.format(java.util.Locale.ROOT, "file%03d.pdf", i)).toList();
        var complete = StageSourceSelection.discoverCurrent(paths);
        String digest = complete.intakeSha256();
        var a = StageSourceSelection.discoverCurrent(paths.subList(0, 128));
        var b = StageSourceSelection.discoverCurrent(paths.subList(128, 129));
        var original = fixture.submission;
        var firstPage = intakeBody(original, digest, a);
        var lastPage = intakeBody(original, digest, b);
        var id = UUID.randomUUID();
        var endpoint = base + id;
        var client = java.net.http.HttpClient.newHttpClient();
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", "{", "alice")).isEqualTo(400);
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "bob")).isBetween(400, 499);
        assertThat(fixture.jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).doesNotContain(id);
        assertThat(fixture.jobs.find(id, TENANT, ALICE.principal())).isEmpty();
        var direct = new org.pangrova.common.client.stage.StageImportRequest(id, original.stageId(),
                UUID.fromString(original.destination().tableId()), a);
        String directBody = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(direct);
        assertThat(intakeHttp(client, base, "POST", directBody, "alice")).isBetween(400, 499);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isBetween(400, 499);
        fixture.membership(false);
        assertThat(intakeHttp(client, endpoint + "/intake/1", "PUT", lastPage, "alice")).isBetween(400, 499);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isBetween(400, 499);
        assertThatThrownBy(() -> fixture.jobs.find(id, TENANT, ALICE.principal()))
                .isInstanceOf(AccessDeniedException.class);
        fixture.membership(true);
        assertThat(fixture.jobs.find(id, TENANT, ALICE.principal())).isEmpty();
        assertThat(intakeHttp(client, endpoint + "/intake/1", "PUT", lastPage, "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/intake/1", "PUT",
                intakeBody(original, digest, StageSourceSelection.discoverCurrent(List.of("mutant.pdf"))),
                "alice")).isBetween(400, 499);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "alice")).isEqualTo(202);
        var job = fixture.jobs.find(id, TENANT, ALICE.principal()).orElseThrow();
        assertThat(job.submission().selection()).isEqualTo(complete);
        assertThat(job.submission().destination().baseVersion()).isEqualTo(2);
        assertThat(job.manifest()).isEmpty();
        assertThat(job.discovered()).isEmpty();
        assertThat(fixture.jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).contains(id);
        var wrong = base + UUID.randomUUID();
        String wrongDigest = "e".repeat(64);
        assertThat(intakeHttp(client, wrong + "/intake/0", "PUT", intakeBody(original, wrongDigest, a), "alice"))
                .isEqualTo(202);
        assertThat(intakeHttp(client, wrong + "/intake/1", "PUT", intakeBody(original, wrongDigest, b), "alice"))
                .isEqualTo(202);
        assertThat(intakeHttp(client, wrong + "/seal-intake", "POST", "", "alice")).isBetween(400, 499);
        assertThat(fixture.jobs.find(UUID.fromString(wrong.substring(base.length())), TENANT, ALICE.principal()))
                .isEmpty();
        // Time advancement, exact expiry and conflicting apply are exercised by the state-machine clock tests.
        fixture.membership(false);
        assertThat(fixture.jobs.expireUnsealedIntakes(1)).isZero();
        fixture.membership(true);
        assertThat(fixture.jobs.find(id, TENANT, ALICE.principal())).isPresent();
        assertThat(intakeHttp(client, wrong + "/seal-intake", "POST", "", "alice")).isBetween(400, 499);
    }

    private static String intakeBody(StageImportJobStore.Submission original, String digest,
            StageSourceSelection selection) {
        return org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                "stageId", original.stageId(), "destinationTableId", original.destination().tableId(),
                "sourceCount", 129, "selectionSha256", digest, "selection", selection));
    }

    private static int intakeHttp(java.net.http.HttpClient client, String url, String method, String body, String actor)
            throws Exception {
        var response = client.send(java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .header("Fixture-Actor", actor).method(method, java.net.http.HttpRequest.BodyPublishers.ofString(body))
                .build(), java.net.http.HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() >= 500) throw new AssertionError(response.statusCode() + " " + response.body());
        return response.statusCode();
    }

    private static final class Fixture {
        private final MetaFileFixture meta;
        private final FileSpaceRegistry spaces;
        private final StageImportJobStore.Submission submission;
        private final StageImportManifest.Source source =
                new StageImportManifest.Source("a source.png", "provider-version", "opaque-tag", 7);
        private final StageImportJobStore jobs;
        private final StageImportCurrentAuthority authority;

        Fixture(MetaFileFixture meta) {
            this(meta, List.of("a source.png", "b.pdf"));
        }

        Fixture(MetaFileFixture meta, List<String> sourcePaths) {
            this.meta = meta;
            var profiles = meta.profiles();
            assertThat(profiles.createIfAbsent(new StorageProfile("profile", StorageType.S3, "test-bucket", "incoming",
                    "https://storage.example", "us-east-1", Map.of(), Map.of()))).isTrue();
            spaces = meta.spaces();
            var stage = spaces.create(definition(), false);
            var target = MetaFileFixture.stageTarget();
            authority = meta.stageAuthority(BACKEND, StageImportSourceOutcomesMetaTest::fileColumn);
            submission = authority.resolve(TENANT, ALICE, new org.pangrova.common.client.stage.StageImportRequest(
                    UUID.randomUUID(), stage.id(), target.tableId(), StageSourceSelection.discoverCurrent(sourcePaths)));
            assertThat(submission.destination().baseVersion()).isEqualTo(2);
            jobs = meta.stageJobs();
            jobs.submit(submission, ALICE);
            var anchors = meta.anchors();
            var owner = acquireDiscovery(anchors, submission, "initial");
            jobs.discover(submission.importId(), source, owner);
            assertThat(anchors.yield(owner)).isTrue();
        }

        void membership(boolean active) {
            try {
                meta.change(active, "TENANT", ALICE.principal(), "reader", "MEMBER");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            } catch (java.io.IOException failed) {
                throw new AssertionError(failed);
            }
        }

        void changeRead(boolean enabled) throws Exception {
            meta.change(enabled, "SCHEMA", "raw", "reader", "READ_STAGE");
        }

        StageImportJobService service() {
            return service(fixturePort(StageImportJobService.Ownership.class, "never", null),
                    (intent, path, actor) -> { throw new AssertionError("Metadata observation entered discovery"); });
        }

        StageImportJobService service(StageImportJobService.Ownership ownership, StageImportJobService.Discovery head) {
            return new StageImportJobService(new StageImportJobService.Dependencies(jobs,
                    meta.publication(),
                    ownership, authority, head,
                    fixturePort(StageImportJobService.Preparation.class, "never", null),
                    fixturePort(StageImportJobService.ChildWriter.class, "never", null)),
                    1, StagePublicationMode.GOVERNED_CONTENT, null);
        }
    }

    private static FileSpaceDefinition definition() {
        return new FileSpaceDefinition(FileSpaceType.STAGE, "lake", "raw", "incoming", true, "profile",
                "s3://test-bucket/incoming", false, "", ALICE.principal());
    }

    static ConnectorTableMetadata fileColumn(TableControlRecord table, UserIdentity actor) {
        assertThat(table.tableId()).isEqualTo(MetaFileFixture.stageTarget().tableId());
        assertThat(actor.principal()).isEqualTo(ALICE.principal());
        var name = new SchemaTableName(table.schema(), table.table());
        return new ConnectorTableMetadata(name, List.of("file"),
                List.of(new ConnectorTableMetadata.Column("file", PangrovaType.STRUCT, OptionalInt.empty(),
                        PangrovaTypeConverter.fromSqlTypeName("FILE"))),
                Map.of("pangrova.file.column.file", "true", "pangrova.file.storage.file", "MANAGED"));
    }

    private static UserIdentity user(String principal) {
        return new UserIdentity(principal, Set.of(), Map.of("tenant_id", TENANT), Instant.EPOCH);
    }

    private static ContainerRequestContext context(UserIdentity actor) {
        return fixturePort(ContainerRequestContext.class, "getProperty", actor);
    }

    /** An explicit single-purpose metadata test port: all other operations fail rather than use storage/owners. */
    private static <T> T fixturePort(Class<T> type, String allowed, Object result) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    if (!method.getName().equals(allowed)) {
                        throw new AssertionError("Unexpected fixture operation: " + method.getName());
                    }
                    if (type == ContainerRequestContext.class
                            && !AuthenticationFilter.USER_IDENTITY_PROPERTY.equals(args[0])) return null;
                    return result;
                }));
    }
}
