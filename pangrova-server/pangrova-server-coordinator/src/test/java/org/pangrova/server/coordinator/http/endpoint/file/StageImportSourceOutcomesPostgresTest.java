package org.pangrova.server.coordinator.http.endpoint.file;

import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportBaseReader;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportAuthority;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.common.enums.StagePublicationMode;

import jakarta.ws.rs.container.ContainerRequestContext;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceAuthority;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;
import org.pangrova.security.api.authorization.TableAccessControl;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportSourceOutcomesPostgresTest {
    private static final String BACKEND = "b".repeat(64);
    private static final String TENANT = "tenant";
    private static final UserIdentity ALICE = user("alice");
    private static final UserIdentity BOB = user("bob");

    @Test
    void sourcePageUsesCurrentAuthorityAndNeverEntersExecutionOrPayloadRoutes() throws Exception {
        sourcePageUsesCurrentAuthorityAndNeverEntersExecutionOrPayloadRoutes(MigratedPostgres.create());
    }

    // The same positive contract can be qualified against an independently migrated PostgreSQL test host.
    void sourcePageUsesCurrentAuthorityAndNeverEntersExecutionOrPayloadRoutes(DataSource db) throws Exception {
        var fixture = new Fixture(db);
        try (var service = fixture.service()) {
            var resource = new StageImportsResource(service, new TenantResolver(fixture.tenants));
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
            fixture.readAllowed.set(false);
            assertThatThrownBy(() -> resource.describeSources(id, 1, 1, context(ALICE)))
                    .isInstanceOf(AccessDeniedException.class);
            fixture.readAllowed.set(true);
            fixture.tenants.removeUserFromTenant(TENANT, ALICE.principal());
            assertThatThrownBy(() -> resource.describeSources(id, 0, 1, context(ALICE)))
                    .isInstanceOf(AuthorizationDeniedException.class);
            fixture.tenants.addUserToTenant(TENANT, ALICE.principal(), TenantRole.MEMBER);
            // An independently recreated Stage cannot resolve the exact submitted Stage incarnation.
            fixture.spaces.drop(FileSpaceType.STAGE, "lake", "raw", "incoming", false);
            fixture.spaces.create(definition(), false);
            assertThatThrownBy(() -> resource.describeSources(id, 1, 1, context(ALICE)))
                    .isInstanceOf(AccessDeniedException.class);
        }
    }

    @Test
    void currentAuthorizedStageRedemptionProjectsCanonicalRootAndLiteralSourcePath() throws Exception {
        currentAuthorizedStageRedemptionProjectsCanonicalRootAndLiteralSourcePath(MigratedPostgres.create());
    }

    // The same positive contract can be qualified against an independently migrated PostgreSQL test host.
    void currentAuthorizedStageRedemptionProjectsCanonicalRootAndLiteralSourcePath(DataSource db) throws Exception {
        var fixture = new Fixture(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        var owner = anchors.tryAcquire(fixture.submission.executionId(), "next-owner", "incarnation",
                Duration.ofMinutes(2)).orElseThrow();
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
        fixture.readAllowed.set(false);
        assertThatThrownBy(() -> fixture.authority.resolveStage(manifest, ALICE))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(anchors.yield(owner)).isTrue();
    }

    @Test
    void discoverySkipsRevokedHeadAndResumesItsOriginalRootAcrossOwners() throws Exception {
        discoverySkipsRevokedHeadAndResumesItsOriginalRootAcrossOwners(MigratedPostgres.create());
    }

    void discoverySkipsRevokedHeadAndResumesItsOriginalRootAcrossOwners(DataSource db) throws Exception {
        var fixture = new Fixture(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        var submission = fixture.submission;
        var id = submission.importId();
        var first = acquireDiscovery(anchors, submission, "first");
        String original = fixture.source.sha256();
        try (var service = fixture.service(discoveryOwnership(anchors, first), (request, path, actor) -> {
            assertThat(path).isEqualTo("b.pdf");
            fixture.tenants.removeUserFromTenant(TENANT, ALICE.principal());
            return new FileStat(path, 7, Instant.EPOCH, "uncertain", "application/pdf", "denied-v1", null, "denied-v1");
        })) {
            assertThat(service.pollOnce()).isZero();
            var durable = fixture.jobs.find(id, TENANT, ALICE.principal()).orElseThrow();
            assertThat(durable.discovered()).containsExactly(fixture.source);
            assertThat(durable.manifest()).isEmpty();
            var resource = new StageImportsResource(service, new TenantResolver(fixture.tenants));
            assertThatThrownBy(() -> resource.describeSources(id.toString(), 1, 1, context(ALICE)))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
        assertThat(anchors.yield(first)).isTrue();
        fixture.tenants.addUserToTenant(TENANT, ALICE.principal(), TenantRole.MEMBER);
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "UPDATE stage_import_jobs SET next_poll_at=clock_timestamp() WHERE import_id=?")) {
            statement.setObject(1, id);
            assertThat(statement.executeUpdate()).isOne();
        }
        var resumed = acquireDiscovery(anchors, submission, "resumed");
        var count = new java.util.concurrent.atomic.AtomicInteger();
        try (var service = fixture.service(discoveryOwnership(anchors, resumed), (request, path, actor) -> {
            assertThat(path).isEqualTo("b.pdf");
            count.incrementAndGet();
            return new FileStat(path, 8, Instant.EPOCH, "current", "application/pdf", "admitted-v2", null, "admitted-v2");
        })) {
            assertThat(service.pollOnce()).isOne();
            assertThat(service.pollOnce()).isOne();
            var resource = new StageImportsResource(service, new TenantResolver(fixture.tenants));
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
        oneSourceDiscoveryDoesNotDecodeItsEntirePreviousRosterAcrossOwners(MigratedPostgres.create());
    }

    void oneSourceDiscoveryDoesNotDecodeItsEntirePreviousRosterAcrossOwners(DataSource db) throws Exception {
        var rosterReads = new AtomicInteger();
        var paths = new java.util.ArrayList<String>();
        paths.add("a source.png");
        java.util.stream.IntStream.range(0, 32).mapToObj(index ->
                "page-%02d.png".formatted(index)).forEach(paths::add);
        paths.add("\uE000.png");
        paths.add("\uD83D\uDE00.png");
        var fixture = new Fixture(trackFullDiscoveryReads(db, rosterReads), paths);
        var anchors = new JdbcExecutionAnchorStore(db);
        var expected = fixture.submission.relativePaths();
        var observed = new java.util.ArrayList<String>();
        var first = acquireDiscovery(anchors, fixture.submission, "first-discovery");
        rosterReads.set(0);
        advanceOriginalDiscovery(fixture, anchors, first, observed, 16);
        assertThat(anchors.yield(first)).isTrue();
        var second = acquireDiscovery(anchors, fixture.submission, "second-discovery");
        advanceOriginalDiscovery(fixture, anchors, second, observed, expected.size() - 1 - 16);
        assertThat(observed).containsExactlyElementsOf(expected.subList(1, expected.size()));
        // No positive source JSON roster is loaded in these one-source polling/checkpoint transactions.
        assertThat(rosterReads).hasValue(0);
        try (var service = fixture.service(discoveryOwnership(anchors, second),
                (request, path, actor) -> { throw new AssertionError("Already discovered source was read twice"); })) {
            assertThat(service.pollOnce()).isOne();
        }
        assertThat(rosterReads).hasValue(2);
        var manifest = fixture.jobs.find(fixture.submission.importId(), TENANT, ALICE.principal())
                .orElseThrow().manifest().orElseThrow();
        assertThat(manifest.sources()).extracting(StageImportManifest.Source::relativePath)
                .containsExactlyElementsOf(expected);
        assertThat(manifest.requireSource(fixture.source.sha256())).isEqualTo(fixture.source);
        assertThat(anchors.yield(second)).isTrue();
    }

    private static void advanceOriginalDiscovery(Fixture fixture, JdbcExecutionAnchorStore anchors,
            ExecutionAnchor owner, List<String> observed, int count) {
        try (var service = fixture.service(discoveryOwnership(anchors, owner), (request, path, actor) -> {
            observed.add(path);
            return new FileStat(path, 8, Instant.EPOCH, "current", "image/png", "version-v1", null, "version-v1");
        })) {
            for (int index = 0; index < count; index++) assertThat(service.pollOnce()).isOne();
        }
    }

    private static DataSource trackFullDiscoveryReads(DataSource db, AtomicInteger reads) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, arguments) -> {
                    var result = invokePort(db, method, arguments);
                    if (!(result instanceof Connection connection)) return result;
                    return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                            new Class<?>[]{Connection.class}, (source, operation, args) -> {
                                if ("prepareStatement".equals(operation.getName()) && args[0] instanceof String sql
                                        && sql.replaceAll("\\s+", " ").contains(
                                                "SELECT relative_path,source_json::text FROM stage_import_job_discovery")) {
                                    reads.incrementAndGet();
                                }
                                return invokePort(connection, operation, args);
                            });
                });
    }

    private static Object invokePort(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static ExecutionAnchor acquireDiscovery(JdbcExecutionAnchorStore anchors,
            StageImportJobStore.Submission submission, String coordinator) {
        return anchors.tryAcquire(submission.executionId(), coordinator, "incarnation", Duration.ofMinutes(2))
                .orElseThrow();
    }

    private static StageImportJobService.Ownership discoveryOwnership(JdbcExecutionAnchorStore anchors,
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
        publicIntakeSealsOnlyItsCompleteExactOwnerSelection(MigratedPostgres.create());
    }

    void publicIntakeSealsOnlyItsCompleteExactOwnerSelection(DataSource db) throws Exception {
        var fixture = new Fixture(db);
        fixture.provisionManagedBase();
        try (var service = fixture.service()) {
            var resource = new StageImportsResource(service, new TenantResolver(fixture.tenants));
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
        fixture.tenants.removeUserFromTenant(TENANT, ALICE.principal());
        assertThat(intakeHttp(client, endpoint + "/intake/1", "PUT", lastPage, "alice")).isBetween(400, 499);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isBetween(400, 499);
        assertThat(fixture.jobs.find(id, TENANT, ALICE.principal())).isEmpty();
        fixture.tenants.addUserToTenant(TENANT, ALICE.principal(), TenantRole.MEMBER);
        try (var connection = fixture.db.getConnection(); var statement = connection.prepareStatement("""
                UPDATE managed_source_heads SET visible_version=visible_version+1
                WHERE catalog_name='lake' AND tenant_id=? AND schema_name='data' AND table_name='events'
                """)) {
            statement.setString(1, TENANT);
            assertThat(statement.executeUpdate()).isOne();
        }
        assertThat(intakeHttp(client, endpoint + "/intake/1", "PUT", lastPage, "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/intake/1", "PUT",
                intakeBody(original, digest, StageSourceSelection.discoverCurrent(List.of("mutant.pdf"))),
                "alice")).isBetween(400, 499);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isEqualTo(202);
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "alice")).isEqualTo(202);
        var job = fixture.jobs.find(id, TENANT, ALICE.principal()).orElseThrow();
        assertThat(job.submission().selection()).isEqualTo(complete);
        assertThat(job.submission().destination().baseVersion()).isOne();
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
        verifyExpiredHttpIntake(base, fixture, client, id, firstPage);
    }

    private static void verifyExpiredHttpIntake(String base, Fixture fixture, java.net.http.HttpClient client,
            UUID sealed, String firstPage) throws Exception {
        UUID expired = UUID.randomUUID();
        String endpoint = base + expired;
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "alice")).isEqualTo(202);
        try (var connection = fixture.db.getConnection(); var statement = connection.prepareStatement(
                "UPDATE stage_import_jobs SET created_at=clock_timestamp()-interval '25 hours' WHERE import_id IN (?,?)")) {
            statement.setObject(1, sealed);
            statement.setObject(2, expired);
            assertThat(statement.executeUpdate()).isEqualTo(2);
        }
        assertThat(intakeHttp(client, endpoint + "/seal-intake", "POST", "", "alice")).isBetween(400, 499);
        fixture.tenants.removeUserFromTenant(TENANT, ALICE.principal());
        try (var concurrent = fixture.db.getConnection(); var lock = concurrent.prepareStatement(
                "SELECT import_id FROM stage_import_jobs WHERE import_id=? FOR UPDATE")) {
            concurrent.setAutoCommit(false);
            lock.setObject(1, expired);
            try (var rows = lock.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(fixture.jobs.expireUnsealedIntakes(1)).isZero();
            }
            concurrent.rollback();
        }
        assertThat(fixture.jobs.expireUnsealedIntakes(1)).isOne();
        assertThat(fixture.jobs.expireUnsealedIntakes(1)).isZero();
        fixture.tenants.addUserToTenant(TENANT, ALICE.principal(), TenantRole.MEMBER);
        assertThat(intakeHttp(client, endpoint + "/intake/0", "PUT", firstPage, "alice")).isBetween(400, 499);
        assertThat(fixture.jobs.find(sealed, TENANT, ALICE.principal())).isPresent();
        assertThat(fixture.jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).doesNotContain(expired);
        try (var connection = fixture.db.getConnection(); var statement = connection.prepareStatement("""
                SELECT job.intake_closed_at IS NOT NULL,job.submission_json ?? 'selection',
                    (SELECT count(*) FROM stage_import_job_intake_pages WHERE import_id=job.import_id),
                    (SELECT count(*) FROM stage_import_job_discovery WHERE import_id=job.import_id)
                FROM stage_import_jobs job WHERE import_id=?
                """)) {
            statement.setObject(1, expired);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getBoolean(1)).isTrue();
                assertThat(rows.getBoolean(2)).isFalse();
                assertThat(rows.getInt(3)).isZero();
                assertThat(rows.getInt(4)).isZero();
            }
        }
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
        private final DataSource db;
        private final JdbcTenantStore tenants;
        private final JdbcFileSpaceRegistry spaces;
        private final StageImportJobStore.Submission submission;
        private final StageImportManifest.Source source =
                new StageImportManifest.Source("a source.png", "provider-version", "opaque-tag", 7);
        private final AtomicBoolean readAllowed = new AtomicBoolean(true);
        private final JdbcExecutionTransactionFence fence = new JdbcExecutionTransactionFence();
        private final JdbcStageImportJobStore jobs;
        private final StageImportCurrentAuthority authority;

        Fixture(DataSource db) {
            this(db, List.of("a source.png", "b.pdf"));
        }

        Fixture(DataSource db, List<String> sourcePaths) {
            this.db = db;
            tenants = new JdbcTenantStore(db);
            tenants.createTenant(new Tenant(TENANT, "isolated Stage metadata fixture", TenantStatus.ACTIVE,
                    new ResourceQuota(0, 0, 0, 0, 0, 0, 0, 0), List.of(), List.of(), "", Map.of(),
                    Instant.EPOCH, "fixture"));
            tenants.addUserToTenant(TENANT, ALICE.principal(), TenantRole.MEMBER);
            tenants.addUserToTenant(TENANT, BOB.principal(), TenantRole.MEMBER);
            var profiles = new JdbcStorageProfileRegistry(db);
            assertThat(profiles.createIfAbsent(new StorageProfile("profile", StorageType.S3, "test-bucket", "incoming",
                    "https://storage.example", "us-east-1", Map.of(), Map.of()))).isTrue();
            var profile = profiles.getCurrentRevision("profile").orElseThrow();
            spaces = new JdbcFileSpaceRegistry(db);
            var stage = spaces.create(definition(), false);
            var target = target();
            var destination = new StageImportJobStore.Destination(target.tableId().toString(),
                    new StageImportRows.Target("lake", "data", "events", "file"), target.formatTableUuid(),
                    target.catalogIncarnationId(), 1, 0);
            submission = new StageImportJobStore.Submission(UUID.randomUUID(), TENANT, ALICE.principal(),
                    stage.id(), stage.updatedAt(), profile.profile().name(), UUID.fromString(profile.incarnationId()),
                    profile.revision(), destination, BACKEND, StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(sourcePaths));
            jobs = new JdbcStageImportJobStore(db, fence);
            jobs.submit(submission, ALICE);
            var anchors = new JdbcExecutionAnchorStore(db);
            var owner = anchors.tryAcquire(submission.executionId(), "owner", "incarnation", Duration.ofMinutes(2))
                    .orElseThrow();
            jobs.discover(submission.importId(), source, owner);
            assertThat(anchors.yield(owner)).isTrue();
            var access = new FileSpaceAccessControl() {
                @Override public void checkCanUseStage(UserIdentity user, String c, String s, String n) {}
                @Override public void checkCanReadStage(UserIdentity user, String c, String s, String n) {
                    if (!readAllowed.get()) throw new AccessDeniedException("Stage access revoked");
                }
            };
            var profileAccess = new StorageProfileAccessControl() {
                @Override public void checkCanReadStorageProfile(UserIdentity user, String profileName) {}
            };
            authority = new StageImportCurrentAuthority(new StageImportCurrentAuthority.Dependencies(
                    spaces, profiles, new JdbcFileSpaceAuthority(db, tenants), access, profileAccess,
                    id -> target.tableId().equals(id) ? Optional.of(target) : Optional.empty(),
                    fixturePort(TableAccessControl.class, "checkCanInsertIntoTable", null),
                    StageSubjectGuard.PUBLICATION_TRANSACTION),
                    new JdbcStageImportBaseReader(db), catalogs(), BACKEND, StagePublicationMode.GOVERNED_CONTENT);
        }

        void provisionManagedBase() throws Exception {
            var destination = submission.destination();
            String catalogSql = """
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('lake','CONNECTOR','lance','ACTIVE','{"warehouse":"s3://test-bucket/warehouse"}',?,1)
                    """;
            String schemaSql = "INSERT INTO managed_source_schemas VALUES ('lake',?,'tenant','data')";
            String tableSql = """
                    INSERT INTO managed_source_heads VALUES ('lake',?,'tenant','data','events',?,
                        's3://test-bucket/warehouse/table.lance',1,2,1,0,decode(repeat('ab',32),'hex'),decode('01','hex'))
                    """;
            try (var connection = db.getConnection();
                    var catalog = connection.prepareStatement(catalogSql);
                    var schema = connection.prepareStatement(schemaSql);
                    var table = connection.prepareStatement(tableSql)) {
                catalog.setString(1, destination.catalogIncarnation());
                catalog.executeUpdate();
                schema.setString(1, destination.catalogIncarnation());
                schema.executeUpdate();
                table.setString(1, destination.catalogIncarnation());
                table.setString(2, destination.physicalTableId());
                table.executeUpdate();
            }
        }

        StageImportJobService service() {
            return service(fixturePort(StageImportJobService.Ownership.class, "never", null),
                    (intent, path, actor) -> { throw new AssertionError("Metadata observation entered discovery"); });
        }

        StageImportJobService service(StageImportJobService.Ownership ownership, StageImportJobService.Discovery head) {
            return new StageImportJobService(new StageImportJobService.Dependencies(jobs,
                    new JdbcStageImportStore(db, fence, new JdbcStageImportAuthority(authority)),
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

    private static TableControlRecord target() {
        return TableControlRecord.builder().tableId(UUID.randomUUID()).name("lake", "data", "events")
                .format("lance").formatTableUuid("physical").formatLocation("s3://test-bucket/table")
                .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED).catalogIncarnationId(UUID.randomUUID().toString())
                .catalogRevision(1L).createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
    }

    private static CatalogReadAccess catalogs() {
        var handle = new ConnectorTableHandle() {};
        var key = new SchemaTableName("data", "events");
        var metadata = new ConnectorTableMetadata(key, List.of("file"),
                List.of(new ConnectorTableMetadata.Column("file", PangrovaType.STRUCT, OptionalInt.empty(),
                        PangrovaTypeConverter.fromSqlTypeName("FILE"))),
                Map.of("pangrova.file.column.file", "true", "pangrova.file.storage.file", "MANAGED"));
        var connector = (ConnectorMetadata) Proxy.newProxyInstance(ConnectorMetadata.class.getClassLoader(),
                new Class<?>[]{ConnectorMetadata.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getTableHandle" -> handle;
                    case "getTableMetadata" -> metadata;
                    default -> throw new AssertionError("Unexpected connector operation: " + method.getName());
                });
        return fixturePort(CatalogReadAccess.class, "getCatalog",
                fixturePort(CatalogHandle.class, "getMetadata", connector));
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
