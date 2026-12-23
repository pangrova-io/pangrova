package org.pangrova.testing.integration.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.query.QueryManagerCollaborators;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.AuthenticationResult;
import org.pangrova.security.api.authentication.Authenticator;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.tenant.QuotaChecker;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.TrainingDatasetsResource;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import javax.sql.DataSource;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs public media admission against exact PostgreSQL query ownership and the existing Stage Worker. */
final class DatasetStagePublicHttpAssertions {
    private static final String TOKEN = "stage-qualification-fixture-token";
    private static final String OTHER_TOKEN = "stage-qualification-other-tenant-token";
    private static final String OTHER_TENANT = "stage-http-other-tenant";
    private static final String OTHER_PRINCIPAL = "stage-http-other-reviewer";
    private static final String SECRET = "stage-qualification-http";
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final HttpClient CLIENT = HttpClient.newBuilder().proxy(ProxySelector.of(null))
            .connectTimeout(TIMEOUT).build();

    record PublishedMedia(Version version, DatasetExternalMediaManifest root) {
        String manifest() { return version.readManifestSha256().orElseThrow(); }
        String path() {
            var key = version.definition().key();
            return "/v1/training-datasets/" + key.id().catalogName() + "/" + key.id().schemaName() + "/"
                    + key.id().datasetName() + "/versions/" + key.version() + "/external-media";
        }
    }

    private DatasetStagePublicHttpAssertions() {}

    static void verify(DataSource db, TrainingDatasetStatementService statements, QueryDispatcher dispatch,
            CoordinatorTaskTracker tracker, S3SdkWireFixture.Session storage, PublishedMedia corrected,
            PublishedMedia withdrawn, PublishedMedia original) throws Exception {
        withServer(db, corrected, statements, dispatch, tracker,
                base -> {
                    verifyRequests(base, storage, corrected, withdrawn);
                    verifyInstalledSdk(base, storage, corrected, withdrawn, original);
                });
    }

    static void approve(DataSource db, TrainingDatasetStatementService statements, QueryDispatcher dispatch,
            CoordinatorTaskTracker tracker, PublishedMedia source, DatasetExternalMediaAnnotation.Command approved)
            throws Exception {
        withServer(db, source, statements, dispatch, tracker, base -> {
            var target = approved.target();
            var selfSubmission = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), UUID.randomUUID(),
                    null, DatasetExternalMediaAnnotation.Action.SUBMIT, target, approved.annotationSha256());
            var selfApproval = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(),
                    selfSubmission.annotationId(), selfSubmission.eventId(),
                    DatasetExternalMediaAnnotation.Action.APPROVE, target, approved.annotationSha256());
            var crossTenant = postAnnotation(base, source, approved, OTHER_TOKEN);
            assertThat(crossTenant.statusCode()).as(crossTenant.body()).isEqualTo(403);
            assertThat(crossTenant.body()).doesNotContain(approved.annotationSha256());
            var submitted = postAnnotation(base, source, selfSubmission, TOKEN);
            assertThat(submitted.statusCode()).as(submitted.body()).isEqualTo(200);
            var refused = postAnnotation(base, source, selfApproval, TOKEN);
            assertThat(refused.statusCode()).as(refused.body()).isEqualTo(400);
            assertThat(refused.body()).contains("non-independent");
            var accepted = postAnnotation(base, source, approved, TOKEN);
            assertThat(accepted.statusCode()).as(accepted.body()).isEqualTo(200);
            assertThat(accepted.headers().firstValue("Cache-Control").orElseThrow()).contains("no-store");
            var event = JsonMapperFactory.create().readTree(accepted.body());
            assertThat(event.required("actor").asText()).isEqualTo("alice");
            assertThat(event.required("command").required("eventId").asText()).isEqualTo(approved.eventId().toString());
            assertThat(event.required("command").required("annotationSha256").asText())
                    .isEqualTo(approved.annotationSha256());
        });
    }

    @FunctionalInterface
    private interface HttpScenario {
        void verify(URI base) throws Exception;
    }

    private static void withServer(DataSource db, PublishedMedia selected, TrainingDatasetStatementService statements,
            QueryDispatcher dispatch, CoordinatorTaskTracker tracker, HttpScenario scenario) throws Exception {
        var defaults = StateJournalConfig.NONE;
        var config = new StateJournalConfig("JDBC", null, defaults.flushIntervalMs(), defaults.batchSize(),
                defaults.retentionHours(), defaults.maxResidentEvents());
        String coordinatorId = "dataset-stage-http-coordinator";
        try (var ownership = new HighAvailabilityCoordinationService(
                    new JdbcDistributedLease(db), new JdbcExecutionAnchorStore(db));
                var durable = new JdbcQueryStateJournal(db, config);
                var authenticator = new AuthenticationManager(List.of(new StageTestIdentity()))) {
            ownership.start(coordinatorId);
            assertThat(ownership.isLeader(coordinatorId)).isTrue();
            dispatch.setOwnershipTracking(ownership, coordinatorId);
            var traces = new OtelExecutionTraceContextFactory();
            var tenants = new JdbcTenantStore(db);
            var tenant = tenants.getTenant(selected.version().definition().key().id().tenantId()).orElseThrow();
            var quota = new ResourceQuota(64L << 20, 4, 4, 10_000, 16L << 20, 100, 100L << 20, 100L << 20);
            tenants.updateTenant(new Tenant(tenant.tenantId(), tenant.name(), tenant.status(), quota,
                    tenant.allowedCatalogs(), tenant.allowedSchemas(), tenant.resourcePool(), tenant.properties(),
                    tenant.createdAt(), tenant.createdBy()));
            if (tenants.getTenant(OTHER_TENANT).isEmpty()) {
                tenants.createTenant(new Tenant(OTHER_TENANT, OTHER_TENANT, tenant.status(), quota,
                        tenant.allowedCatalogs(), tenant.allowedSchemas(), tenant.resourcePool(), tenant.properties(),
                        tenant.createdAt(), tenant.createdBy()));
                tenants.addUserToTenant(OTHER_TENANT, OTHER_PRINCIPAL,
                        org.pangrova.security.api.enums.TenantRole.MEMBER);
            }
            var resolver = new TenantResolver(tenants);
            var audit = QueryManagerCollaborators.audit(null, null, null, dispatch, null);
            var queries = new QueryManager(new QueryManagerContext(dispatch, TestObservability.TRACING, null,
                    QueryManagerCollaborators.tenant(resolver, new QuotaChecker()),
                    QueryManagerCollaborators.admission(null, null), audit,
                    QueryManagerCollaborators.journal(durable, audit), null, traces));
            queries.setLocalCoordinatorId(coordinatorId);
            var clock = Clock.systemUTC();
            var reads = new TrainingDatasetReadService(statements, queries, dispatch, tracker,
                    events -> events.forEach(queries.getStateJournal()::appendTaskEvent), TIMEOUT, clock);
            var resource = new TrainingDatasetsResource(reads, resolver, traces, clock, false,
                    (caller, stream, interval) -> List.of(), (caller, stream) -> Optional.empty());
            var resources = new ResourceConfig().register(resource).register(JacksonFeature.class)
                    .register(new AuthenticationFilter(authenticator, SECRET)).register(CoordinatorExceptionMapper.class);
            var context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            context.setContextPath("/");
            context.addServlet(new ServletHolder(new ServletContainer(resources)), "/*");
            var server = EmbeddedHttpServerFactory.create(0, context);
            server.start();
            try {
                var base = URI.create("http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server));
                scenario.verify(base);
            } finally {
                server.stop();
            }
        }
    }

    private static void verifyRequests(URI base, S3SdkWireFixture.Session storage,
            PublishedMedia corrected, PublishedMedia withdrawn) throws Exception {
        String discover = corrected.path() + "?manifestSha256=" + corrected.manifest();
        int beforeRejected = storage.wire().requests().size();
        assertThat(get(base, discover, false).statusCode()).isEqualTo(401);
        var rejected = postWindow(base, withdrawn);
        assertThat(rejected.statusCode()).as(rejected.body()).isEqualTo(403);
        assertThat(get(base, withdrawn.path() + "?manifestSha256=" + withdrawn.manifest(), true).statusCode())
                .isEqualTo(403);
        assertThat(rejected.body()).contains("original retained media lineage and approvals")
                .doesNotContain("providerVersion", "versionId", "objectKey", "scopeSha256");
        String snapshotPath = withdrawn.path().replace("/external-media", "/open-snapshot");
        var snapshot = HttpRequest.newBuilder(base.resolve(snapshotPath)).timeout(TIMEOUT)
                .header("Authorization", "Bearer " + TOKEN).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JsonMapperFactory.create().createObjectNode()
                        .put("manifestSha256", withdrawn.manifest()).toString())).build();
        var deniedSnapshot = CLIENT.send(snapshot, HttpResponse.BodyHandlers.ofString());
        assertThat(deniedSnapshot.statusCode()).as(deniedSnapshot.body()).isEqualTo(403);
        assertThat(deniedSnapshot.body()).doesNotContain("resultEndpoint");
        assertThat(storage.wire().requests()).hasSize(beforeRejected);
        var metadata = get(base, discover, true);
        assertThat(metadata.statusCode()).as(metadata.body()).isEqualTo(200);
        assertThat(metadata.headers().firstValue("Cache-Control").orElseThrow()).contains("no-store");
        assertThat(metadata.body()).doesNotContain("providerVersion", "versionId", "objectKey", "scopeSha256");
        var root = JsonMapperFactory.create().readTree(metadata.body());
        assertThat(root.required("mediaRootSha256").asText()).isEqualTo(corrected.root().sha256());
        assertThat(root.required("members").get(0).required("memberId").asText()).isEqualTo("corrected");
        var response = postWindow(base, corrected);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        var body = JsonMapperFactory.create().readTree(response.body());
        assertThat(body.required("manifestSha256").asText()).isEqualTo(corrected.manifest());
        assertThat(body.required("mediaRootSha256").asText()).isEqualTo(corrected.root().sha256());
        assertThat(new String(Base64.getDecoder().decode(body.required("data").asText()), StandardCharsets.UTF_8))
                .isEqualTo("corrected-labels");
        verifyBinaryWindows(base, storage, corrected, withdrawn);
    }

    /** A separate installed client process verifies the public wire rather than a direct Java service adapter. */
    private static void verifyInstalledSdk(URI base, S3SdkWireFixture.Session storage,
            PublishedMedia corrected, PublishedMedia withdrawn, PublishedMedia original) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) {
            return; // The regular JVM integration profile has no Python dependency.
        }
        runInstalledMediaProbe(python, base, corrected, original, "read");
        int beforeRejected = storage.wire().requests().size();
        runInstalledMediaProbe(python, base, corrected, withdrawn, "deny");
        assertThat(storage.wire().requests()).hasSize(beforeRejected);
    }

    private static void runInstalledMediaProbe(String python, URI base, PublishedMedia corrected,
            PublishedMedia other, String mode) throws Exception {
        var key = corrected.version().definition().key();
        var otherKey = other.version().definition().key();
        var member = other.root().members().get(0);
        var script = """
                import sys
                from dataclasses import replace
                from pangrova import Client
                from pangrova.dataset_client import get_snapshot_dataset_manifest
                from pangrova.dataset_external_media import (
                    ExternalMediaManifest, ExternalMediaMember, ExternalMediaWindowRequest,
                    discover_external_media, read_external_media_window, read_external_media_windows,
                )
                from pangrova.errors import RequestError

                (base, token, catalog, schema, name, version, manifest, root, other_catalog,
                 other_schema, other_name, other_version, other_manifest, other_root, member_id,
                 offset, length, object_sha, mode) = sys.argv[1:]
                with Client(base, token=token, allow_insecure=True, max_retries=0) as client:
                    if mode == "read":
                        for cat, sch, dataset_name, ver, digest, media_root, expected in (
                            (catalog, schema, name, version, manifest, root, b"corrected-labels"),
                            (other_catalog, other_schema, other_name, other_version, other_manifest,
                             other_root, b"raw-labels"),
                        ):
                            dataset = get_snapshot_dataset_manifest(client, cat, sch, dataset_name, int(ver))
                            assert dataset.manifest_sha256 == digest
                            media = discover_external_media(client, dataset)
                            assert media.media_root_sha256 == media_root
                            member = media.members[0]
                            assert len(media.members) == 1 and member.length == len(expected)
                            assert read_external_media_window(
                                client, media, member.member_id, offset=member.offset,
                                length=member.length) == expected
                            assert read_external_media_windows(client, media, member.member_id, (
                                ExternalMediaWindowRequest("tail", member.offset + 4, member.length - 4),
                                ExternalMediaWindowRequest("head", member.offset, 4),
                            )) == (expected[4:], expected[:4])
                    else:
                        # Use the original, valid publication receipt, not a fabricated new root.
                        current = get_snapshot_dataset_manifest(client, catalog, schema, name, int(version))
                        stale = replace(current, catalog=other_catalog, schema=other_schema, name=other_name,
                                        version=int(other_version), manifest_sha256=other_manifest)
                        member = ExternalMediaMember(member_id, int(offset), int(length), object_sha)
                        media = ExternalMediaManifest(stale, other_root, (member,))
                        for denied in (
                            lambda: discover_external_media(client, stale),
                            lambda: read_external_media_window(
                                client, media, member_id, offset=int(offset), length=1),
                            lambda: read_external_media_windows(client, media, member_id, (
                                ExternalMediaWindowRequest("withdrawn", int(offset), 1),)),
                        ):
                            try:
                                denied()
                            except RequestError as error:
                                assert error.status == 403, str(error)
                            else:
                                raise AssertionError("Withdrawn ancestor permitted installed SDK media access")
                print("installed SDK retained media " + mode + " verified")
                """;
        var log = java.nio.file.Files.createTempFile("dataset-stage-sdk-", ".log");
        try {
            var process = new ProcessBuilder(python, "-I", "-c", script, base.toString(), TOKEN,
                    key.id().catalogName(), key.id().schemaName(), key.id().datasetName(),
                    Long.toString(key.version()), corrected.manifest(), corrected.root().sha256(),
                    otherKey.id().catalogName(), otherKey.id().schemaName(), otherKey.id().datasetName(),
                    Long.toString(otherKey.version()), other.manifest(), other.root().sha256(),
                    member.memberId(), Long.toString(member.offset()), Long.toString(member.length()),
                    member.objectSha256(), mode).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            try {
                assertThat(process.waitFor(45, java.util.concurrent.TimeUnit.SECONDS))
                        .as("Installed SDK retained media process completed").isTrue();
                String output = java.nio.file.Files.readString(log);
                assertThat(process.exitValue()).as(output).isZero();
                assertThat(output).contains("installed SDK retained media " + mode + " verified");
            } finally {
                process.destroyForcibly();
            }
        } finally {
            java.nio.file.Files.deleteIfExists(log);
        }
    }

    private static void verifyBinaryWindows(URI base, S3SdkWireFixture.Session storage, PublishedMedia corrected,
            PublishedMedia withdrawn) throws Exception {
        var authorized = postBinaryWindows(base, corrected, "labels", "corrected");
        assertThat(authorized.statusCode()).isEqualTo(200);
        assertThat(authorized.headers().firstValue("Cache-Control").orElseThrow()).contains("no-store");
        assertThat(authorized.headers().firstValueAsLong("Content-Length").orElseThrow())
                .isEqualTo(authorized.body().length);
        var wire = ByteBuffer.wrap(authorized.body());
        assertThat(wire.getLong()).isEqualTo(0x50474d5730303031L);
        var receipt = new byte[wire.getInt()];
        wire.get(receipt);
        var metadata = JsonMapperFactory.create().readTree(receipt);
        assertThat(metadata.required("manifestSha256").asText()).isEqualTo(corrected.manifest());
        assertThat(metadata.required("mediaRootSha256").asText()).isEqualTo(corrected.root().sha256());
        assertThat(metadata.required("windows")).hasSize(2);
        assertThat(metadata.required("windows").get(0).required("requestId").asText()).isEqualTo("labels");
        assertThat(metadata.required("windows").get(1).required("requestId").asText()).isEqualTo("corrected");
        var data = new byte[wire.remaining()];
        wire.get(data);
        assertThat(new String(data, StandardCharsets.UTF_8)).isEqualTo("labelscorrected");

        int beforeRejected = storage.wire().requests().size();
        assertThat(postBinaryWindows(base, corrected, "duplicate", "duplicate").statusCode()).isEqualTo(400);
        var rejected = postBinaryWindows(base, withdrawn, "labels", "adjusted");
        assertThat(rejected.statusCode()).isEqualTo(403);
        assertThat(new String(rejected.body(), StandardCharsets.UTF_8))
                .contains("original retained media lineage and approvals")
                .doesNotContain("PGMW0001", "providerVersion", "objectKey");
        assertThat(storage.wire().requests()).hasSize(beforeRejected);
    }

    private static HttpResponse<byte[]> postBinaryWindows(URI base, PublishedMedia media, String suffix, String prefix)
            throws Exception {
        var member = media.root().members().get(0);
        var request = JsonMapperFactory.create().createObjectNode().put("manifestSha256", media.manifest())
                .put("mediaRootSha256", media.root().sha256());
        var windows = request.putArray("windows");
        windows.addObject().put("requestId", suffix).put("memberId", member.memberId())
                .put("offset", member.offset() + member.length() - 6).put("length", 6);
        windows.addObject().put("requestId", prefix).put("memberId", member.memberId())
                .put("offset", member.offset()).put("length", Math.toIntExact(member.length() - 7));
        var http = HttpRequest.newBuilder(base.resolve(media.path() + "/windows")).timeout(TIMEOUT)
                .header("Authorization", "Bearer " + TOKEN).header("Content-Type", "application/json")
                .header("Accept", "application/vnd.pangrova.dataset-media-windows")
                .POST(HttpRequest.BodyPublishers.ofString(request.toString())).build();
        return CLIENT.send(http, HttpResponse.BodyHandlers.ofByteArray());
    }

    private static HttpResponse<String> get(URI base, String target, boolean authenticated) throws Exception {
        var request = HttpRequest.newBuilder(base.resolve(target)).timeout(TIMEOUT).GET();
        if (authenticated) request.header("Authorization", "Bearer " + TOKEN);
        return CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> postWindow(URI base, PublishedMedia media) throws Exception {
        var member = media.root().members().get(0);
        JsonNode body = JsonMapperFactory.create().createObjectNode().put("manifestSha256", media.manifest())
                .put("mediaRootSha256", media.root().sha256()).put("memberId", member.memberId())
                .put("offset", member.offset()).put("length", Math.toIntExact(member.length()));
        var request = HttpRequest.newBuilder(base.resolve(media.path() + "/window")).timeout(TIMEOUT)
                .header("Authorization", "Bearer " + TOKEN).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString())).build();
        return CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> postAnnotation(URI base, PublishedMedia source,
            DatasetExternalMediaAnnotation.Command command, String token) throws Exception {
        var target = command.target();
        var json = JsonMapperFactory.create().createObjectNode()
                .put("eventId", command.eventId().toString()).put("annotationId", command.annotationId().toString())
                .put("action", command.action().name()).put("annotationSha256", command.annotationSha256());
        if (command.predecessor() == null) {
            json.putNull("predecessor");
        } else {
            json.put("predecessor", command.predecessor().toString());
        }
        json.putObject("target").put("manifestSha256", target.manifestSha256())
                .put("mediaRootSha256", target.mediaRootSha256()).put("memberId", target.memberId())
                .put("offset", target.offset()).put("length", target.length()).put("taxonomySha256",
                        target.taxonomySha256());
        var request = HttpRequest.newBuilder(base.resolve(source.path() + "/annotation-events")).timeout(TIMEOUT)
                .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json.toString())).build();
        return CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static final class StageTestIdentity implements Authenticator {
        @Override public String getName() { return "dataset-stage-test-identity"; }
        @Override public void init(Map<String, String> config) {}
        @Override public boolean supports(AuthenticationRequest request) { return true; }
        @Override public boolean isHealthy() { return true; }
        @Override public void close() {}
        @Override public AuthenticationResult authenticate(AuthenticationRequest request) {
            if (OTHER_TOKEN.equals(request.token())) {
                return AuthenticationResult.success(new UserIdentity(OTHER_PRINCIPAL, Set.of(), Map.of(),
                        Instant.EPOCH));
            }
            if (!TOKEN.equals(request.token())) return AuthenticationResult.failure("Unknown test credential");
            return AuthenticationResult.success(new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH));
        }
    }
}
