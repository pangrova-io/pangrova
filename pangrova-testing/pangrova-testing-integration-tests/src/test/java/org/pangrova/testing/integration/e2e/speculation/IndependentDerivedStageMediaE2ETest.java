package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Tag;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.ai.control.feature.DatasetDefinitionJson;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.integration.e2e.ai.SharedAiProvider;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.core.sync.RequestBody;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.ArrayList;
import java.util.Base64;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real candidate: source/derived Stage retention and ordinary Native snapshot Flight on the tested wheel. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentDerivedStageMediaE2ETest extends ContainerTestBase {
    private static final String BASE = "/v1/training-datasets/spec_catalog/default/";
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;

    @Test
    void approvedDerivedMediaAndItsSqlRowsReopenThenDenyWithdrawnLineage() throws Exception {
        verifyApprovedDerivedMedia(false);
    }

    @Test
    void pagedSingletonOriginalBindsCurrentDerivedReadAuthorityToNativeFlight() throws Exception {
        verifyApprovedDerivedMedia(true);
    }

    private static void verifyApprovedDerivedMedia(boolean pagedSource) throws Exception {
        try (var storage = IndependentStageStorage.retainedMedia();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            processes.enableRetainedExternalMediaQualification();
            processes.enableInsertOnlyWriter("spec_catalog", "labels");
            processes.startCoordinatorAndFirstWorker();
            processes.createSourceCatalog();
            processes.startSecondWorker();
            String table = "spec_catalog.default.labels";
            processes.command("CREATE TABLE " + table + " (id BIGINT)", FLIGHT);
            processes.command("INSERT INTO " + table + " VALUES (7)", FLIGHT);
            long snapshot;
            try (var c = processes.openJdbc(); var s = c.createStatement();
                    var rows = s.executeQuery("SELECT snapshot_id FROM " + table + "$refs WHERE name='main'")) {
                assertThat(rows.next()).isTrue();
                snapshot = rows.getLong(1);
                assertThat(rows.next()).isFalse();
            }
            var files = processes.stageAuthority();
            files.reviewerCatalog();
            var profile = files.profile(storage.sourceProfile(), "spec_process_operator", "spec_target_insert");
            processes.command("CREATE EXTERNAL STAGE spec_catalog.default.landing URL = '"
                    + storage.stageLocation() + "' STORAGE_PROFILE = '" + IndependentStageStorage.PROFILE + "'", FLIGHT);
            var stage = files.stage("landing", "spec_process_operator", "spec_target_insert");
            var horizon = Instant.now().plus(Duration.ofMinutes(15));
            var raw = retained(storage, stage, profile, horizon.plusSeconds(60), "raw", "raw-labels");
            var derived = retained(storage, stage, profile, horizon.plusSeconds(60), "corrected", "corrected-labels");
            var sourceDef = definition(table, snapshot, horizon, raw);
            if (pagedSource) {
                var members = new ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
                for (int i = 0; i < 8; i++) {
                    String id = "clip-%02d".formatted(i);
                    members.add(retained(storage, stage, profile, horizon.plusSeconds(60), id, "original-" + id));
                }
                members.add(raw);
                publishPagedOriginal(processes, sourceDef, members);
            } else {
                publish(processes, "raw_media", sourceDef);
            }
            var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
            String srcPath = BASE + "raw_media/versions/1";
            String sourceManifest = api.get(srcPath).required("manifestSha256").asText();
            String sourceRoot = api.get(srcPath + "/external-media?manifestSha256=" + sourceManifest)
                    .required("mediaRootSha256").asText();
            UUID annotation = UUID.randomUUID();
            UUID submitted = UUID.randomUUID();
            UUID approved = UUID.randomUUID();
            String digest = Sha256Digests.sha256Hex("corrected");
            var target = JsonMapperFactory.create().createObjectNode().put("manifestSha256", sourceManifest)
                    .put("mediaRootSha256", sourceRoot).put("memberId", raw.memberId()).put("offset", raw.offset())
                    .put("length", raw.length()).put("taxonomySha256", "8".repeat(64));
            var submit = command(annotation, submitted, null, "SUBMIT", digest, target);
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + processes.coordinatorPort()
                    + srcPath + "/external-media/annotation-events")).timeout(Duration.ofSeconds(30))
                    .header("Authorization", processes.insertedFixtureAuthentication().authorizationHeader())
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(submit.toString())).build();
            var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            api.json("POST", srcPath + "/external-media/annotation-events",
                    command(annotation, approved, submitted, "APPROVE", digest, target));
            var derivedDef = definition(table, snapshot, horizon, derived);
            var recipe = derivedDef.putObject("external_media_derivation").put("programVersion", "labels-v1")
                    .put("programSha256", "1".repeat(64)).put("parametersSha256", "2".repeat(64))
                    .putNull("modelSha256").putNull("supersedes")
                    .put("outputSchemaSha256", api.get(srcPath).required("schemaSha256").asText());
            recipe.putObject("outputMembers").put(derived.memberId(), derived.objectSha256());
            recipe.putObject("original").put("catalog", "spec_catalog").put("schema", "default")
                    .put("dataset", "raw_media").put("version", 1).put("manifestSha256", sourceManifest)
                    .put("mediaRootSha256", sourceRoot);
            recipe.putArray("annotationApprovals").addObject().put("annotationId", annotation.toString())
                    .put("eventId", approved.toString()).put("annotationSha256", digest);
            publish(processes, "derived_media", derivedDef);
            String outPath = BASE + "derived_media/versions/1";
            if (pagedSource) {
                // The original bounded publication checks one source page per request.
                for (int attempt = 0; attempt < 3 && !"PUBLISHED".equals(
                        api.get(outPath).required("state").asText()); attempt++) {
                    processes.query("ALTER TRAINING DATASET spec_catalog.default.derived_media PUBLISH VERSION 1",
                            FLIGHT);
                }
                assertThat(api.get(outPath).required("state").asText()).isEqualTo("PUBLISHED");
            }
            String outManifest = api.get(outPath).required("manifestSha256").asText();
            String outRoot = api.get(outPath + "/external-media?manifestSha256=" + outManifest)
                    .required("mediaRootSha256").asText();
            processes.command("INSERT INTO " + table + " VALUES (9)", FLIGHT);
            String prefix = pagedSource ? "paged_" : "";
            processes.verifyInstalledDerivedStageMedia(prefix + "read", sourceManifest, sourceRoot, outManifest, outRoot);
            if (pagedSource) {
                requireBoundFlight(processes, api, outPath, outManifest, List.of(7L));
                processes.restartQueryCoordinator();
                api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                processes.verifyInstalledDerivedStageMedia(
                        prefix + "read", sourceManifest, sourceRoot, outManifest, outRoot);
                requireBoundFlight(processes, api, outPath, outManifest, List.of(7L));
            }
            String activeRead = null;
            SingletonPagedOutput singleton = null;
            String singletonRead = null;
            SingletonPagedOutput revisedSingleton = null;
            String revisedSingletonRead = null;
            SingletonPagedOutput recursiveSingleton = null;
            String recursiveSingletonRead = null;
            if (pagedSource) {
                var rawOriginal = new SingletonOriginal(srcPath, sourceManifest, sourceRoot,
                        recipe.required("annotationApprovals"));
                singleton = verifySingletonPagedOutput(processes, storage, stage, profile, horizon,
                        rawOriginal, null, false);
                revisedSingleton = verifySingletonPagedOutput(processes, storage, stage, profile, horizon,
                        rawOriginal, singleton, false);
                var recursiveOriginal = new SingletonOriginal(
                        singleton.path(), singleton.manifest(), singleton.root(), null);
                recursiveSingleton = verifySingletonPagedOutput(processes, storage, stage, profile, horizon,
                        recursiveOriginal, null, true);
                var recursiveOpened = api.json("POST", recursiveSingleton.path() + "/open-snapshot",
                        JsonMapperFactory.shared().createObjectNode().put("manifestSha256", recursiveSingleton.manifest()));
                recursiveSingletonRead = recursiveOpened.required("readId").asText();
                requireBoundReadRow(processes, recursiveSingletonRead,
                        DatasetDerivedMediaAuthority.subjectSha256(processes.authenticatedFixtureActor()), "ACTIVE");
                var revisedOpened = api.json("POST", revisedSingleton.path() + "/open-snapshot",
                        JsonMapperFactory.shared().createObjectNode().put("manifestSha256", revisedSingleton.manifest()));
                revisedSingletonRead = revisedOpened.required("readId").asText();
                requireBoundReadRow(processes, revisedSingletonRead,
                        DatasetDerivedMediaAuthority.subjectSha256(processes.authenticatedFixtureActor()), "ACTIVE");
                var singletonOpened = api.json("POST", singleton.path() + "/open-snapshot",
                        JsonMapperFactory.shared().createObjectNode().put("manifestSha256", singleton.manifest()));
                singletonRead = singletonOpened.required("readId").asText();
                requireBoundReadRow(processes, singletonRead,
                        DatasetDerivedMediaAuthority.subjectSha256(processes.authenticatedFixtureActor()), "ACTIVE");
                var openRequest = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", outManifest);
                var opened = api.json("POST", outPath + "/open-snapshot", openRequest);
                activeRead = opened.required("readId").asText();
                requireBoundReadRow(processes, activeRead,
                        DatasetDerivedMediaAuthority.subjectSha256(processes.authenticatedFixtureActor()), "ACTIVE");
            }
            api.json("POST", srcPath + "/external-media/annotation-events",
                    command(annotation, UUID.randomUUID(), approved, "WITHDRAW", digest, target));
            if (activeRead != null) {
                String revokedRead = activeRead;
                String revokedSingleton = singletonRead;
                String revokedRevisedSingleton = revisedSingletonRead;
                String revokedRecursiveSingleton = recursiveSingletonRead;
                String subject = DatasetDerivedMediaAuthority.subjectSha256(processes.authenticatedFixtureActor());
                Awaitility.await("withdrawal drains the exact already opened derived read")
                        .atMost(Duration.ofSeconds(60))
                        .untilAsserted(() -> {
                            requireBoundReadRow(processes, revokedRead, subject, "DRAINED");
                            requireBoundReadRow(processes, revokedSingleton, subject, "DRAINED");
                            requireBoundReadRow(processes, revokedRevisedSingleton, subject, "DRAINED");
                            requireBoundReadRow(processes, revokedRecursiveSingleton, subject, "DRAINED");
                        });
            }
            int beforeDenied = storage.retainedMediaRequests();
            processes.verifyInstalledDerivedStageMedia(prefix + "deny", sourceManifest, sourceRoot, outManifest, outRoot);
            if (singleton != null) {
                processes.verifyInstalledDerivedStageMedia("singleton_paged_deny", Long.toString(singleton.snapshot()), "",
                        singleton.manifest(), singleton.root());
                processes.verifyInstalledDerivedStageMedia("singleton_audit_paged_deny",
                        Long.toString(revisedSingleton.snapshot()), "", revisedSingleton.manifest(), revisedSingleton.root());
                processes.verifyInstalledDerivedStageMedia("singleton_recursive_paged_deny",
                        Long.toString(recursiveSingleton.snapshot()), "", recursiveSingleton.manifest(), recursiveSingleton.root());
            }
            assertThat(storage.retainedMediaRequests()).isEqualTo(beforeDenied);
            processes.verifyInstalledDerivedStageMedia(prefix + "raw", sourceManifest, sourceRoot, outManifest, outRoot);
            storage.requireRetainedMediaTraffic();
        }
    }

    private record SingletonPagedOutput(String path, String manifest, String root, long snapshot) {}

    private record SingletonOriginal(String path, String manifest, String root,
            com.fasterxml.jackson.databind.JsonNode approvals) {}

    private static SingletonPagedOutput verifySingletonPagedOutput(IndependentLocalProcesses processes,
            IndependentStageStorage storage, org.pangrova.file.api.space.FileSpace stage,
            org.pangrova.file.api.profile.StorageProfileRevision profile, Instant horizon, SingletonOriginal original,
            SingletonPagedOutput prior, boolean recursive) throws Exception {
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        var mapper = JsonMapperFactory.shared();
        String prefix = recursive ? "singleton_recursive" : (prior == null ? "singleton" : "singleton_audit");
        long value = recursive ? 57 : (prior == null ? 55 : 56);
        String table = "spec_catalog.default." + prefix + "_labels";
        processes.command("CREATE TABLE " + table + " (id BIGINT)", FLIGHT);
        processes.command("INSERT INTO " + table + " VALUES (" + value + ")", FLIGHT);
        long snapshot;
        try (var c = processes.openJdbc(); var q = c.createStatement();
                var rows = q.executeQuery("SELECT snapshot_id FROM " + table + "$refs WHERE name='main'")) {
            assertThat(rows.next()).isTrue();
            snapshot = rows.getLong(1);
            assertThat(rows.next()).isFalse();
        }
        var members = new ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
        for (int i = 0; i < 9; i++) {
            String id = (prefix + "-%02d").formatted(i);
            members.add(retained(storage, stage, profile, horizon.plusSeconds(60), id, "transformed-" + id));
        }
        var left = new DatasetMediaPageDeclaration.Page(0,
                new DatasetExternalMediaManifest.Declaration(members.subList(0, 8)), List.of());
        var right = new DatasetMediaPageDeclaration.Page(1,
                new DatasetExternalMediaManifest.Declaration(members.subList(8, 9)), List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 9,
                DatasetMediaPageDeclaration.combine(
                        DatasetMediaPageDeclaration.leafSha256(0, 8, left.canonicalWire()),
                        DatasetMediaPageDeclaration.leafSha256(1, 1, right.canonicalWire())));
        String dataset = recursive ? "paged_recursive_singleton_media" : "paged_singleton_derived_media";
        String name = "spec_catalog.default." + dataset;
        int version = prior == null ? 1 : 2;
        String path = BASE + dataset + "/versions/" + version;
        var definition = definition(table, snapshot, horizon, members.get(0));
        definition.set("external_media", mapper.valueToTree(header));
        var recipe = definition.putObject("external_media_derivation").put("programVersion", "singleton-labels")
                .put("programSha256", "3".repeat(64)).put("parametersSha256", "4".repeat(64))
                .putNull("modelSha256").putNull("supersedes")
                .put("outputSchemaSha256", api.get(original.path()).required("schemaSha256").asText());
        recipe.set("outputDeclaration", mapper.valueToTree(header));
        recipe.putObject("original").put("catalog", "spec_catalog").put("schema", "default")
                .put("dataset", recursive ? "paged_singleton_derived_media" : "raw_media")
                .put("version", 1).put("manifestSha256", original.manifest()).put("mediaRootSha256", original.root());
        if (original.approvals() != null) recipe.set("annotationApprovals", original.approvals());
        if (prior != null) {
            recipe.putObject("supersedes").put("catalog", "spec_catalog").put("schema", "default")
                    .put("dataset", "paged_singleton_derived_media").put("version", 1)
                    .put("manifestSha256", prior.manifest()).put("mediaRootSha256", prior.root());
        }
        processes.query("CREATE TRAINING DATASET " + name + " VERSION " + version + " AS '"
                + definition.toString().replace("'", "''") + "'", FLIGHT);
        processes.verifyInstalledDerivedStageMedia(prefix + "_paged_publish", mapper.writeValueAsString(header),
                mapper.writeValueAsString(List.of(left.declaration(), right.declaration())), "", "");
        String manifest = api.get(path).required("manifestSha256").asText();
        String root = api.get(path + "/external-media?manifestSha256=" + manifest).required("mediaRootSha256").asText();
        assertThat(root).isNotEqualTo(original.root());
        processes.command("INSERT INTO " + table + " VALUES (" + (value + 100) + ")", FLIGHT);
        processes.verifyInstalledDerivedStageMedia(prefix + "_paged_read", Long.toString(snapshot), "", manifest, root);
        requireBoundFlight(processes, api, path, manifest, List.of(value));
        return new SingletonPagedOutput(path, manifest, root, snapshot);
    }

    private static void publishPagedOriginal(IndependentLocalProcesses processes, ObjectNode definition,
            List<DatasetExternalMediaManifest.DeclaredMember> members) throws Exception {
        var left = new DatasetMediaPageDeclaration.Page(0,
                new DatasetExternalMediaManifest.Declaration(members.subList(0, 8)), List.of());
        var right = new DatasetMediaPageDeclaration.Page(1,
                new DatasetExternalMediaManifest.Declaration(members.subList(8, 9)), List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 9,
                DatasetMediaPageDeclaration.combine(
                        DatasetMediaPageDeclaration.leafSha256(0, 8, left.canonicalWire()),
                        DatasetMediaPageDeclaration.leafSha256(1, 1, right.canonicalWire())));
        var mapper = JsonMapperFactory.shared();
        definition.set("external_media", mapper.valueToTree(header));
        processes.query("CREATE TRAINING DATASET spec_catalog.default.raw_media VERSION 1 AS '"
                + definition.toString().replace("'", "''") + "'", FLIGHT);
        processes.verifyInstalledDerivedStageMedia("paged_publish", mapper.writeValueAsString(header),
                mapper.writeValueAsString(List.of(left.declaration(), right.declaration())), "", "");
    }

    static void requireBoundFlight(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String path, String manifest, List<Long> expectedRows)
            throws Exception {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest);
        var opened = api.json("POST", path + "/open-snapshot", request);
        assertThat(opened.required("manifestSha256").asText()).isEqualTo(manifest);
        String readId = opened.required("readId").asText();
        var endpoint = JsonMapperFactory.shared().treeToValue(opened.required("resultEndpoint"), ResultEndpoint.class);
        assertThat(endpoint.protocol()).isEqualTo(FLIGHT.value());
        String subject = DatasetDerivedMediaAuthority.subjectSha256(processes.authenticatedFixtureActor());
        requireBoundReadRow(processes, readId, subject, "ACTIVE");
        var rows = new ArrayList<Long>();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var stream = client.openResult(endpoint, opened.required("admissionDeadlineEpochMs").asLong())) {
            while (stream.next()) rows.add(((Number) stream.value(0)).longValue());
        }
        assertThat(rows).containsExactlyElementsOf(expectedRows);
        Awaitility.await("derived snapshot Flight reaches terminal success").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode()).isEqualTo(204);
        Awaitility.await("original derived read truly drains").atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> requireBoundReadRow(processes, readId, subject, "DRAINED"));
    }

    static void requireBoundReadRow(IndependentLocalProcesses processes, String readId, String subject,
            String expectedState) throws Exception {
        var scope = processes.stageAuthority();
        var row = scope.meta().derivedRead(scope.coordinator(), readId);
        assertThat(row.state()).isEqualTo(expectedState);
        assertThat(row.subject()).isEqualTo(subject);
        assertThat(row.revision()).isPositive().isEqualTo(row.witnessRevision());
        assertThat(row.generation()).isPositive().isEqualTo(row.witnessGeneration());
        assertThat(row.fence()).isPositive();
        if ("DRAINED".equals(expectedState)) assertThat(row.anchorLive()).isFalse();
    }

    /** Real external text input, original generated-column owner and independent provider oracle.
     * FILE-to-row provenance is checked by this end-to-end qualification, not inferred from a digest.
     */
    @Test
    @Tag("ai-provider")
    void retainedStageTextBindsActualModelExecutionToPublishedDatasetVectorRows() throws Exception {
        retainedStageTextBindsActualModelExecutionToPublishedDatasetVectorRows(false, null);
    }

    @Test
    void versionedS3GeneratedValuesBindTheOriginalStageInputThroughPrivateWitnessAndSdk() throws Exception {
        retainedStageTextBindsActualModelExecutionToPublishedDatasetVectorRows(true, null);
    }

    @Test
    void versionedOssGeneratedValuesReadOriginalInputThroughNativeSdkWireAndInstalledSdk(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path scratch) throws Exception {
        try (var oss = new GeneratedValuesOssObjects(scratch)) {
            retainedStageTextBindsActualModelExecutionToPublishedDatasetVectorRows(true, oss);
            oss.requireOriginalNativeReads();
        }
    }

    private void retainedStageTextBindsActualModelExecutionToPublishedDatasetVectorRows(boolean remote,
            GeneratedValuesOssObjects oss) throws Exception {
        try (var provider = new SharedAiProvider(); var storage = IndependentStageStorage.retainedMedia()) {
            var config = provider.prepare();
            String model = config.configForPlugin("ai-inference").get("models.embedding.provider-revision-sha256");
            assertThat(Sha256Digests.isSha256Hex(model)).isTrue();
            try (var processes = IndependentLocalProcesses.indexed(config)) {
                processes.enableRetainedExternalMediaQualification();
                if (remote) {
                    if (oss == null) processes.configureGeneratedValuesS3(storage);
                    else processes.configureGeneratedValuesOss(storage, oss);
                    IndependentAiProcessesE2ETest.startGeneratedTablesWithConfiguredArtifactRoot(processes, provider, storage);
                    if (oss == null) processes.enrollGeneratedValuesS3(storage);
                    else processes.enrollGeneratedValuesOss(oss);
                } else {
                    IndependentAiProcessesE2ETest.startGeneratedTables(processes, provider, storage);
                }
                String rawTable = "spec_catalog.default.model_input";
                processes.command("CREATE TABLE " + rawTable + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + rawTable + " VALUES (1), (2)", FLIGHT);
                long rawSnapshot;
                try (var c = processes.openJdbc(); var stmt = c.createStatement();
                        var rows = stmt.executeQuery("SELECT snapshot_id FROM " + rawTable + "$refs WHERE name='main'")) {
                    assertThat(rows.next()).isTrue();
                    rawSnapshot = rows.getLong(1);
                    assertThat(rows.next()).isFalse();
                }
                var files = processes.stageAuthority();
                var profile = files.profile(storage.sourceProfile(), "spec_process_operator");
                processes.command("CREATE EXTERNAL STAGE spec_catalog.default.landing URL = '"
                        + storage.stageLocation() + "' STORAGE_PROFILE = '" + IndependentStageStorage.PROFILE + "'", FLIGHT);
                var stage = files.stage("landing", "spec_process_operator");
                var horizon = Instant.now().plus(Duration.ofMinutes(15));
                var original = List.of(
                        retained(storage, stage, profile, horizon.plusSeconds(60), "document-a", "Red apples and trees"),
                        retained(storage, stage, profile, horizon.plusSeconds(60), "document-b", "Blue ocean and waves"));
                var raw = definition(rawTable, rawSnapshot, horizon, original.get(0));
                raw.set("external_media", JsonMapperFactory.create().valueToTree(
                        new DatasetExternalMediaManifest.Declaration(original)));
                publish(processes, "model_raw", raw);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var rawPath = BASE + "model_raw/versions/1";
                String manifest = api.get(rawPath).required("manifestSha256").asText();
                String root = api.get(rawPath + "/external-media?manifestSha256=" + manifest)
                        .required("mediaRootSha256").asText();

                String name = "model_vectors";
                String table = "spec_catalog.default." + name;
                int dimension = SharedAiProvider.EMBEDDING_DIMENSION;
                processes.command("CREATE TABLE " + table + " (id BIGINT, source_manifest VARCHAR, source_root VARCHAR, "
                        + "member_id VARCHAR, slice_sha VARCHAR, model_sha VARCHAR, content VARCHAR, embedding VECTOR("
                        + dimension + ") GENERATED ALWAYS AS (AI_EMBED('" + SharedAiProvider.EMBEDDING_LOGICAL_MODEL
                        + "', content)) EMBEDDING MODE ASYNC)", FLIGHT);
                var receipts = new ArrayList<ModelInput>();
                var originals = new java.util.ArrayList<IndependentGeneratedAppend>();
                for (int index = 0; index < original.size(); index++) {
                    int id = index + 1;
                    var member = original.get(index);
                    byte[] input = originalWindow(api, rawPath, manifest, root, member);
                    // No lossy substitution of an invalid UTF-8 byte sequence.
                    String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(input)).toString();
                    String digest = Sha256Digests.sha256Hex(input);
                    assertThat(digest).isEqualTo(member.objectSha256());
                    float[] independent = provider.directEmbedding(SharedAiProvider.DOCUMENT_PREFIX + text);
                    receipts.add(new ModelInput(id, member.memberId(), digest, independent));
                    long before = provider.requestCount("/v1/embeddings");
                    var append = processes.command("INSERT INTO " + table + " (id, source_manifest, source_root, member_id,"
                            + " slice_sha, model_sha, content) VALUES (" + id + ", '" + manifest + "', '" + root + "', '"
                            + member.memberId() + "', '" + digest + "', '" + model + "', '"
                            + text.replace("'", "''") + "')", FLIGHT);
                    var originalGeneration = Awaitility.await("original Stage INSERT " + append.queryId())
                            .atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(250))
                            .ignoreException(AssertionError.class).until(() -> IndependentGeneratedAppend.observe(processes,
                                    append.queryId(), "spec_catalog", "default", name, "embedding", id),
                                    java.util.Objects::nonNull);
                    assertThat(originalGeneration.receipt().workerIncarnations()).isNotEmpty();
                    assertThat(provider.requestCount("/v1/embeddings")).isGreaterThan(before);
                    originals.add(originalGeneration);
                }
                var produced = originals.get(originals.size() - 1);
                var published = produced.receipt();
                if (!remote) processes.startSecondWorker();
                long beforeRead = provider.requestCount("/v1/embeddings");
                var outputs = new ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
                var witness = JsonMapperFactory.create().createObjectNode().put("snapshot", published.snapshot())
                        .put("generationManifestSha256", published.manifestDigest())
                        .put("commitFingerprint", published.commitFingerprint()).put("modelSha256", model)
                        .put("sourceManifest", manifest).put("sourceRoot", root).put("dimension", dimension);
                var rowWitness = witness.putArray("rows");
                try (var c = processes.openJdbc(); var stmt = c.createStatement();
                        var rows = stmt.executeQuery("SELECT id,source_manifest,source_root,member_id,slice_sha,model_sha,"
                                + "embedding FROM " + table + " FOR VERSION AS OF " + published.snapshot() + " ORDER BY id")) {
                    for (var input : receipts) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getInt(1)).isEqualTo(input.id());
                        assertThat(rows.getString(2)).isEqualTo(manifest);
                        assertThat(rows.getString(3)).isEqualTo(root);
                        assertThat(rows.getString(4)).isEqualTo(input.member());
                        assertThat(rows.getString(5)).isEqualTo(input.sha256());
                        assertThat(rows.getString(6)).isEqualTo(model);
                        byte[] bytes = readExactModelVector(rows.getArray(7), dimension, input.independent());
                        var output = retainedBytes(storage, stage, profile, horizon.plusSeconds(60),
                                input.member() + "-vector", ".f32", bytes);
                        outputs.add(output);
                        rowWitness.addObject().put("id", input.id()).put("memberId", input.member())
                                .put("sliceSha256", input.sha256()).put("outputMemberId", output.memberId())
                                .put("outputSha256", output.objectSha256());
                    }
                    assertThat(rows.next()).isFalse();
                }
                requireExactInputWitnesses(produced, processes.warehouse().resolve("dataset-artifacts"),
                        dimension, rowWitness, remote ? storage : null, oss);
                if (oss != null) oss.clearRequestsAfterReplacement();
                // These exact rows came from the published generation, not a new provider call.
                assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(beforeRead);
                var derived = JsonMapperFactory.create().createObjectNode()
                        .put("source_query", "SELECT id,source_manifest,source_root,member_id,slice_sha,model_sha,embedding FROM "
                                + table).put("retention_until_epoch_ms", horizon.toEpochMilli()).put("read_strategy", "SNAPSHOT");
                derived.putObject("source_snapshots").put(table, published.snapshot());
                var declared = derived.putObject("schema").put("id", "BIGINT");
                List<ConnectorTableMetadata.Column> columns = new ArrayList<>();
                columns.add(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT));
                for (String field : List.of("source_manifest", "source_root", "member_id", "slice_sha", "model_sha")) {
                    declared.put(field, "VARCHAR");
                    columns.add(new ConnectorTableMetadata.Column(field, PangrovaType.VARCHAR));
                }
                declared.put("embedding", "VECTOR(" + dimension + ")");
                columns.add(new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR, OptionalInt.empty(),
                        new org.pangrova.types.VectorType(dimension, org.pangrova.types.enums.VectorElementType.FLOAT)));
                String schema = Sha256Digests.sha256Hex(NativeDatasetSchemaCompiler.compile(columns).schema().toByteArray());
                derived.putArray("lineage").add(table);
                derived.set("external_media", JsonMapperFactory.create().valueToTree(
                        new DatasetExternalMediaManifest.Declaration(outputs)));
                String receiptSha = DatasetDefinitionJson.fragmentSha256(witness);
                var recipe = derived.putObject("external_media_derivation").put("programVersion", "retained-text-vector-v1")
                        .put("programSha256", Sha256Digests.sha256Hex("retained-text-vector-v1:exact-source-generated-row"))
                        .put("parametersSha256", receiptSha).put("modelSha256", model)
                        .putNull("supersedes").put("outputSchemaSha256", schema);
                var originalReceipt = produced.nativeReceipt(SharedAiProvider.EMBEDDING_LOGICAL_MODEL);
                assertThat(originalReceipt.sourceSnapshot()).isEqualTo(published.snapshot());
                assertThat(originalReceipt.sourceId()).isEqualTo(table);
                recipe.set("nativeGeneratedValue", JsonMapperFactory.create().valueToTree(originalReceipt));
                var members = recipe.putObject("outputMembers");
                outputs.forEach(output -> members.put(output.memberId(), output.objectSha256()));
                recipe.putObject("original").put("catalog", "spec_catalog").put("schema", "default")
                        .put("dataset", "model_raw").put("version", 1).put("manifestSha256", manifest)
                        .put("mediaRootSha256", root);
                // The original generation and independently read local files are real
                // fixture evidence, not a trusted production Worker readback. The
                // new public native receipt must fail closed until that owner exists.
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> publish(processes, "native_model_vectors_unqualified", derived))
                        .hasStackTraceContaining("requires trusted original Worker input witness readback");
                // Retain the existing external-derivation positive control. Its success is not
                // native provenance: only the subsequent signed original Worker may supply that.
                var external = derived.deepCopy();
                ((ObjectNode) external.required("external_media_derivation")).remove("nativeGeneratedValue");
                publish(processes, "model_vectors_external", external);
                String fixtureImage = System.getProperty("pangrova.e2e.ai.image-id");
                assertThat(fixtureImage).matches("sha256:[0-9a-f]{64}");
                var qualificationReport = witness.deepCopy().put("modelFixtureImageId", fixtureImage);
                // The fixture signer is deliberately isolated. It receives the already observed actual
                // image/model, Stage windows, original physical v3 artifacts and vector comparison;
                // it cannot sign anything before those independent checks succeed.
                var report = java.nio.file.Files.createTempFile(
                        processes.warehouse(), "actual-generated-witness-", ".json");
                java.nio.file.Files.writeString(report, qualificationReport.toString());
                processes.restartWithGeneratedInputWitnessFixture(report);
                var wrong = derived.deepCopy();
                ((ObjectNode) wrong.required("external_media_derivation")).put("modelSha256", "f".repeat(64));
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> publish(processes, "native_model_vectors_wrong_model", wrong))
                        .hasStackTraceContaining("differs from original model artifact or signature");
                var wrongManifest = derived.deepCopy();
                ((ObjectNode) wrongManifest.required("external_media_derivation").required("nativeGeneratedValue"))
                        .put("manifestSha256", "e".repeat(64));
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> publish(processes, "native_model_vectors_wrong_manifest", wrongManifest))
                        .hasStackTraceContaining("differs from the immutable published manifest");
                // A different legitimate retained Stage root of the same extent must still fail after
                // actual held readback. It cannot be qualified only by row count or user-supplied digest.
                var different = List.of(
                        retained(storage, stage, profile, horizon.plusSeconds(60), "other-document-a", "Wrong input A"),
                        retained(storage, stage, profile, horizon.plusSeconds(60), "other-document-b", "Wrong input B"));
                var alternate = definition(rawTable, rawSnapshot, horizon, different.get(0));
                alternate.set("external_media", JsonMapperFactory.create().valueToTree(
                        new DatasetExternalMediaManifest.Declaration(different)));
                publish(processes, "model_wrong_input", alternate);
                String wrongPath = BASE + "model_wrong_input/versions/1";
                String wrongInputManifest = api.get(wrongPath).required("manifestSha256").asText();
                String wrongInputRoot = api.get(wrongPath + "/external-media?manifestSha256=" + wrongInputManifest)
                        .required("mediaRootSha256").asText();
                var wrongInput = derived.deepCopy();
                ((ObjectNode) wrongInput.required("external_media_derivation").required("original"))
                        .put("dataset", "model_wrong_input").put("manifestSha256", wrongInputManifest)
                        .put("mediaRootSha256", wrongInputRoot);
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> publish(processes, "native_model_vectors_wrong_input", wrongInput))
                        .hasStackTraceContaining("unmatched Stage bytes");
                long beforeQualification = provider.requestCount("/v1/embeddings");
                // This is the actual public Native-bound derivation positive, not the external recipe.
                publish(processes, "model_vectors", derived);
                assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(beforeQualification);
                var path = BASE + "model_vectors/versions/1";
                String derivedManifest = api.get(path).required("manifestSha256").asText();
                String derivedRoot = api.get(path + "/external-media?manifestSha256=" + derivedManifest)
                        .required("mediaRootSha256").asText();
                var proof = files.meta().derivedRecipe(files.coordinator(), "spec_catalog", "default", "model_vectors",
                        1, derivedManifest, derivedRoot);
                assertThat(proof.parameters()).isEqualTo(receiptSha);
                assertThat(proof.model()).isEqualTo(model);
                assertThat(proof.recipe()).isEqualTo(DatasetDefinitionJson.fragmentSha256(recipe));
                assertThat(proof.generation()).isEqualTo(originalReceipt.generation());
                // Advance the live generated table. The exact Dataset must still
                // read only its original two physical rows and original generation.
                var later = processes.command("INSERT INTO " + table + " (id, content) VALUES (3, 'later unrelated row')", FLIGHT);
                String originalSnapshot = published.snapshot();
                Awaitility.await("later generated generation").atMost(Duration.ofMinutes(2)).untilAsserted(() ->
                        assertThat(IndependentGeneratedAppend.observe(processes, later.queryId(), "spec_catalog", "default",
                                name, "embedding", 3).receipt().snapshot()).isNotEqualTo(originalSnapshot));
                long beforeReopen = provider.requestCount("/v1/embeddings");
                processes.verifyInstalledModelVector(derivedManifest, derivedRoot, witness.toString());
                processes.verifyInstalledModelVector(derivedManifest, derivedRoot, witness.toString());
                assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(beforeReopen);
                storage.requireRetainedMediaTraffic();
            }
        }
    }

    private static byte[] readExactModelVector(java.sql.Array actual, int dimension, float[] independent)
            throws java.sql.SQLException {
        var payload = ByteBuffer.allocate(dimension * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        try {
            var values = actual.getArray();
            assertThat(java.lang.reflect.Array.getLength(values)).isEqualTo(dimension);
            for (int j = 0; j < dimension; j++) {
                float value = ((Number) java.lang.reflect.Array.get(values, j)).floatValue();
                assertThat(value).isFinite().isCloseTo(independent[j], org.assertj.core.data.Offset.offset(0.00001f));
                payload.putFloat(value);
            }
            return payload.array();
        } finally {
            actual.free();
        }
    }

    /**
     * Independent physical oracle for this small local Native qualification.
     * Read the original immutable, checksum-pinned v3 artifacts (not an SDK self-report),
     * pair them by the original source object and row locator, and compare their
     * input witness to the observed Stage window and published output vector bytes.
     */
    private static void requireExactInputWitnesses(IndependentGeneratedAppend produced, java.nio.file.Path artifactRoot,
            int dimension, com.fasterxml.jackson.databind.node.ArrayNode expected,
            IndependentStageStorage remote, GeneratedValuesOssObjects oss) throws Exception {
        var pairs = new java.util.HashMap<String, java.util.Map<String, byte[]>>();
        assertThat(produced.formatMajor()).isEqualTo(3);
        assertThat(produced.objects()).hasSize(expected.size() * 2);
        for (var object : produced.objects()) {
            assertThat(object.getRowCount()).as("One admitted source row per physical object in fixture").isOne();
            var pair = pairs.computeIfAbsent(object.getSourceObjectId(), ignored -> new java.util.HashMap<>());
            assertThat(pair).doesNotContainKey(object.getObjectRole());
            String uri = object.getOpaqueUri(), digest = java.util.HexFormat.of().formatHex(
                    object.getChecksum().getDigest().toByteArray());
            long size = object.getSizeBytes();

            byte[] content;
            if (remote == null) {
                assertThat(object.hasExactRevision()).isFalse();
                assertThat(object.getS3VersionId()).isEmpty();
                content = readExactArtifact(artifactRoot, uri, size, digest);
            } else {
                assertThat(object.hasExactRevision()).isTrue();
                var original = org.pangrova.protocol.storage.ObjectRevisionCodec.decode(object.getExactRevision());
                assertThat(original.matchesArtifact(java.net.URI.create(uri), size, object.getS3VersionId())).isTrue();
                var provider = original.provider().name();
                var key = original.objectKey();
                var version = original.versionId();
                var storageRoot = oss == null ? "s3://" + remote.sourceBucket() + "/" + GeneratedValuesVersionedFixture.PREFIX
                        : oss.root();
                var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                        org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.REVISION_PROFILE,
                        original.provider(), storageRoot, oss == null ? remote.directEndpoint().toString() : oss.endpoint(),
                        oss == null ? "us-east-1" : "cn-hangzhou", java.util.Map.of(),
                        java.util.Map.of("path-style-access", "true"));
                String prefix = GeneratedValuesVersionedFixture.PREFIX + "/";
                assertThat(key).startsWith(prefix);
                assertThat(location.exactRevision(key.substring(prefix.length()), version, size)).isEqualTo(original);
                content = oss == null
                        ? GeneratedValuesVersionedFixture.readOriginalThenReplaceLatest(remote, uri, size, digest, provider, key, version)
                        : oss.readOriginalThenReplaceLatest(uri, size, digest, provider, key, version);
            }
            pair.put(object.getObjectRole(), content);
        }
        assertThat(pairs).hasSize(expected.size());
        var unmatched = new java.util.HashMap<String, com.fasterxml.jackson.databind.node.ObjectNode>();
        expected.forEach(row -> {
            var id = row.required("sliceSha256").asText();
            assertThat(unmatched).doesNotContainKey(id);
            unmatched.put(id, (com.fasterxml.jackson.databind.node.ObjectNode) row);
        });
        for (var entry : pairs.entrySet()) {
            var pair = entry.getValue();
            assertThat(pair.keySet()).containsExactlyInAnyOrder("GENERATED_VALUES", "ROW_LOCATORS");
            var values = ByteBuffer.wrap(pair.get("GENERATED_VALUES")).order(ByteOrder.LITTLE_ENDIAN);
            var locators = ByteBuffer.wrap(pair.get("ROW_LOCATORS")).order(ByteOrder.LITTLE_ENDIAN);
            requireMagic(values, "PGGENV03");
            assertThat(values.getInt()).isEqualTo(3);
            assertThat(values.getInt()).isEqualTo(1);
            assertThat(values.getInt()).isEqualTo(dimension);
            assertThat(values.getInt()).isEqualTo(1);
            assertThat(values.getLong()).isEqualTo(1);
            assertThat(values.get()).isEqualTo((byte) 1);
            byte[] vector = new byte[Math.multiplyExact(dimension, Float.BYTES)];
            values.get(vector);
            assertThat(values.get()).isEqualTo((byte) 1);
            byte[] source = new byte[32];
            values.get(source);
            assertThat(values.hasRemaining()).isFalse();
            requireMagic(locators, "PGRVLOC2");
            assertThat(locators.getInt()).isEqualTo(1);
            assertThat(locators.getInt()).isEqualTo(1);
            assertThat(locators.getLong()).isEqualTo(1);
            long position = locators.getLong();
            assertThat(position).isZero(); // One actual row in each independently committed source file.
            assertThat(locators.hasRemaining()).isFalse();
            var row = unmatched.remove(java.util.HexFormat.of().formatHex(source));
            assertThat(row).as("Original independently observed Stage bytes bind one native physical row").isNotNull();
            assertThat(Sha256Digests.sha256Hex(vector)).isEqualTo(row.required("outputSha256").asText());
            row.put("sourceObjectId", entry.getKey()).put("physicalRowPosition", position);
        }
        assertThat(unmatched).isEmpty();
    }

    private static byte[] readExactArtifact(java.nio.file.Path root, String location, long length, String digest)
            throws java.io.IOException {
        var actual = location.startsWith("file:")
                ? java.nio.file.Path.of(java.net.URI.create(location)) : java.nio.file.Path.of(location);
        actual = actual.toRealPath();
        assertThat(actual.startsWith(root.toRealPath())).isTrue();
        assertThat(length).isBetween(1L, 4L * 1024 * 1024);
        assertThat(java.nio.file.Files.size(actual)).isEqualTo(length);
        try (var input = java.nio.file.Files.newInputStream(actual)) {
            byte[] bytes = input.readNBytes(Math.toIntExact(length + 1));
            assertThat(bytes).hasSize(Math.toIntExact(length));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(digest);
            return bytes;
        }
    }

    private static void requireMagic(ByteBuffer buffer, String expected) {
        byte[] bytes = new byte[8];
        buffer.get(bytes);
        assertThat(new String(bytes, StandardCharsets.US_ASCII)).isEqualTo(expected);
    }

    private record ModelInput(int id, String member, String sha256, float[] independent) {}

    private static byte[] originalWindow(IndependentDatasetSnapshotE2ETest.Api api, String path, String manifest,
            String root, DatasetExternalMediaManifest.DeclaredMember member) throws Exception {
        var request = JsonMapperFactory.create().createObjectNode().put("manifestSha256", manifest)
                .put("mediaRootSha256", root).put("memberId", member.memberId()).put("offset", member.offset())
                .put("length", member.length());
        var response = api.json("POST", path + "/external-media/window", request);
        assertThat(response.required("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(response.required("mediaRootSha256").asText()).isEqualTo(root);
        assertThat(response.required("memberId").asText()).isEqualTo(member.memberId());
        assertThat(response.required("offset").asLong()).isEqualTo(member.offset());
        byte[] bytes = Base64.getDecoder().decode(response.required("data").asText());
        assertThat(bytes.length).isEqualTo(member.length());
        assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(response.required("windowSha256").asText());
        return bytes;
    }

    static ObjectNode command(UUID annotation, UUID event, UUID prior, String action, String digest,
            JsonNode target) {
        var value = JsonMapperFactory.create().createObjectNode().put("annotationId", annotation.toString())
                .put("eventId", event.toString()).put("action", action).put("annotationSha256", digest);
        if (prior == null) {
            value.putNull("predecessor");
        } else {
            value.put("predecessor", prior.toString());
        }
        value.set("target", target);
        return value;
    }

    private static ObjectNode definition(String table, long snapshot, Instant horizon,
            DatasetExternalMediaManifest.DeclaredMember member) {
        var value = JsonMapperFactory.create().createObjectNode().put("source_query", "SELECT id FROM " + table)
                .put("retention_until_epoch_ms", horizon.toEpochMilli()).put("read_strategy", "SNAPSHOT");
        value.putObject("source_snapshots").put(table, Long.toString(snapshot));
        value.putObject("schema").put("id", "BIGINT");
        value.putArray("lineage").add(table);
        value.set("external_media", JsonMapperFactory.create().valueToTree(
                new DatasetExternalMediaManifest.Declaration(List.of(member))));
        return value;
    }

    private static void publish(IndependentLocalProcesses processes, String name, ObjectNode definition)
            throws Exception {
        processes.query("CREATE TRAINING DATASET spec_catalog.default." + name + " VERSION 1 AS '"
                + definition.toString().replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET spec_catalog.default." + name + " PUBLISH VERSION 1", FLIGHT);
    }

    static DatasetExternalMediaManifest.DeclaredMember retained(IndependentStageStorage storage,
            org.pangrova.file.api.space.FileSpace stage,
            org.pangrova.file.api.profile.StorageProfileRevision profile, Instant through, String member,
            String value) {
        return retainedBytes(storage, stage, profile, through, member, ".json",
                value.getBytes(StandardCharsets.UTF_8));
    }

    private static DatasetExternalMediaManifest.DeclaredMember retainedBytes(IndependentStageStorage storage,
            org.pangrova.file.api.space.FileSpace stage,
            org.pangrova.file.api.profile.StorageProfileRevision profile, Instant through, String member,
            String suffix, byte[] bytes) {
        return retainedAt(storage, stage, profile, through, member, suffix, bytes, "input");
    }

    static DatasetExternalMediaManifest.DeclaredMember retainedAt(IndependentStageStorage storage,
            org.pangrova.file.api.space.FileSpace stage,
            org.pangrova.file.api.profile.StorageProfileRevision profile, Instant through, String member,
            String suffix, byte[] bytes, String prefix) {
        String path = member + suffix;
        var location = new ObjectLocation(storage.sourceProfile(), prefix);
        var uploaded = storage.objects().putObject(r -> r.bucket(storage.sourceBucket()).key(location.key(path)),
                RequestBody.fromBytes(bytes));
        storage.objects().putObjectRetention(r -> r.bucket(storage.sourceBucket()).key(location.key(path))
                .versionId(uploaded.versionId()).retention(lock -> lock.mode("COMPLIANCE").retainUntilDate(through)));
        var head = storage.objects().headObject(r -> r.bucket(storage.sourceBucket()).key(location.key(path))
                .versionId(uploaded.versionId()));
        assertThat(head.objectLockModeAsString()).isEqualTo("COMPLIANCE");
        assertThat(head.objectLockRetainUntilDate()).isAfter(through.minusSeconds(1));
        var current = storage.objects().putObject(r -> r.bucket(storage.sourceBucket()).key(location.key(path)),
                RequestBody.fromString("different current bytes"));
        assertThat(current.versionId()).isNotEqualTo(uploaded.versionId());
        return new DatasetExternalMediaManifest.DeclaredMember(member, stage.id(), stage.updatedAt(),
                IndependentStageStorage.PROFILE, UUID.fromString(profile.incarnationId()), profile.revision(), path,
                location.exactRevision(path, uploaded.versionId(), bytes.length), Sha256Digests.sha256Hex(bytes),
                0, bytes.length);
    }
}
