package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.testkit.ContainerTestBase;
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
            var db = processes.metadataDataSource();
            var profiles = new JdbcStorageProfileRegistry(db);
            assertThat(profiles.createIfAbsent(storage.sourceProfile())).isTrue();
            var grants = new JdbcGrantStore(db);
            // The independent LDAP reviewer uses the same tenant but only this isolated test catalog.
            grants.addGrant(PrivilegeGrant.of("spec_target_insert", Privilege.ALL,
                    "CATALOG", "spec_catalog", "*", "*", null));
            for (String role : List.of("spec_process_operator", "spec_target_insert")) {
                for (Privilege privilege : List.of(Privilege.READ_STORAGE_PROFILE, Privilege.VIEW_STORAGE_PROFILE)) {
                    grants.addGrant(PrivilegeGrant.of(role, privilege, "STORAGE_PROFILE",
                            IndependentStageStorage.PROFILE, null, null, null));
                }
            }
            processes.command("CREATE EXTERNAL STAGE spec_catalog.default.landing URL = '"
                    + storage.stageLocation() + "' STORAGE_PROFILE = '" + IndependentStageStorage.PROFILE + "'", FLIGHT);
            for (String role : List.of("spec_process_operator", "spec_target_insert")) {
                grants.addGrant(PrivilegeGrant.of(role, Privilege.USAGE_STAGE,
                        "STAGE", "spec_catalog", "default", "landing", null));
            }
            var stage = new JdbcFileSpaceRegistry(db).find(FileSpaceType.STAGE, "spec_catalog", "default", "landing")
                    .orElseThrow();
            var profile = profiles.getCurrentRevision(IndependentStageStorage.PROFILE).orElseThrow();
            var horizon = Instant.now().plus(Duration.ofMinutes(15));
            var raw = retained(storage, stage, profile, horizon.plusSeconds(60), "raw", "raw-labels");
            var derived = retained(storage, stage, profile, horizon.plusSeconds(60), "corrected", "corrected-labels");
            var sourceDef = definition(table, snapshot, horizon, raw);
            publish(processes, "raw_media", sourceDef);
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
            String outManifest = api.get(outPath).required("manifestSha256").asText();
            String outRoot = api.get(outPath + "/external-media?manifestSha256=" + outManifest)
                    .required("mediaRootSha256").asText();
            processes.command("INSERT INTO " + table + " VALUES (9)", FLIGHT);
            processes.verifyInstalledDerivedStageMedia("read", sourceManifest, sourceRoot, outManifest, outRoot);
            api.json("POST", srcPath + "/external-media/annotation-events",
                    command(annotation, UUID.randomUUID(), approved, "WITHDRAW", digest, target));
            int beforeDenied = storage.retainedMediaRequests();
            processes.verifyInstalledDerivedStageMedia("deny", sourceManifest, sourceRoot, outManifest, outRoot);
            assertThat(storage.retainedMediaRequests()).isEqualTo(beforeDenied);
            processes.verifyInstalledDerivedStageMedia("raw", sourceManifest, sourceRoot, outManifest, outRoot);
            storage.requireRetainedMediaTraffic();
        }
    }

    private static ObjectNode command(UUID annotation, UUID event, UUID prior, String action, String digest,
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

    private static DatasetExternalMediaManifest.DeclaredMember retained(IndependentStageStorage storage,
            org.pangrova.file.api.space.FileSpace stage,
            org.pangrova.file.api.profile.StorageProfileRevision profile, Instant through, String member,
            String value) {
        var bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String path = member + ".json";
        var location = new ObjectLocation(storage.sourceProfile(), "input");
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
