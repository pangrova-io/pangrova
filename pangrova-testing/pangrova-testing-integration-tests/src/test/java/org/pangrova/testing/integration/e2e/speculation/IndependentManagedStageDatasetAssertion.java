package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.crypto.Sha256Digests;
import software.amazon.awssdk.core.sync.RequestBody;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Candidate: connect the exact winning Native Stage publication, not an authored row, to Dataset custody. */
final class IndependentManagedStageDatasetAssertion {
    private IndependentManagedStageDatasetAssertion() {}

    static void verify(Path root, IndependentStageStorage storage, IndependentLocalProcesses processes,
            String catalog, String table, FrozenStagePublicationAssertions.Published original,
            ExactManagedFileReference reference) throws Exception {
        var provider = new FileStorageConfig(storage.workerProperties(root.resolve("dataset-scope-only")));
        var location = BlobStorageFactory.requireExactManagedLocation(provider.providerProperties(),
                ServiceLoader.load(BlobStorageFactory.class));
        var source = original.sources().get(0);
        assertThat(source.scopeSha256()).isEqualTo(location.revisionScopeSha256());
        var profile = location.profile();
        var db = processes.metadataDataSource();
        var profiles = new JdbcStorageProfileRegistry(db);
        assertThat(profiles.createIfAbsent(profile)).isTrue();
        var grants = new JdbcGrantStore(db);
        grants.addGrant(PrivilegeGrant.of("spec_target_insert", Privilege.ALL,
                "CATALOG", "spec_catalog", "*", "*", null));
        grants.addGrant(PrivilegeGrant.of("spec_target_insert", Privilege.SELECT,
                "TABLE", catalog, "default", table, null));
        for (String role : List.of("spec_process_operator", "spec_target_insert")) {
            for (Privilege privilege : List.of(Privilege.READ_STORAGE_PROFILE, Privilege.VIEW_STORAGE_PROFILE)) {
                grants.addGrant(PrivilegeGrant.of(role, privilege, "STORAGE_PROFILE",
                        profile.name(), null, null, null));
            }
        }
        processes.command("CREATE EXTERNAL STAGE spec_catalog.default.managed_dataset_media URL = 's3://"
                + profile.bucket() + "/" + location.baseKey() + "' STORAGE_PROFILE = '" + profile.name() + "'",
                ResultProtocol.GRPC_TLS);
        for (String role : List.of("spec_process_operator", "spec_target_insert")) {
            grants.addGrant(PrivilegeGrant.of(role, Privilege.USAGE_STAGE, "STAGE",
                    "spec_catalog", "default", "managed_dataset_media", null));
        }
        var stage = new JdbcFileSpaceRegistry(db).find(FileSpaceType.STAGE, "spec_catalog", "default",
                "managed_dataset_media").orElseThrow();
        var revision = profiles.getCurrentRevision(profile.name()).orElseThrow();
        var horizon = Instant.now().plus(Duration.ofMinutes(15));
        storage.objects().putObjectRetention(r -> r.bucket(storage.managedBucket()).key(source.key())
                .versionId(source.version()).retention(lock -> lock.mode("COMPLIANCE")
                        .retainUntilDate(horizon.plusSeconds(60))));
        var locked = storage.objects().headObject(r -> r.bucket(storage.managedBucket()).key(source.key())
                .versionId(source.version()));
        assertThat(locked.objectLockModeAsString()).isEqualTo("COMPLIANCE");
        assertThat(locked.objectLockRetainUntilDate()).isAfter(horizon);
        assertThat(source.key()).startsWith(location.baseKey() + "/");
        String path = source.key().substring(location.baseKey().length() + 1);
        var exact = location.exactRevision(path, source.version(), source.bytes());
        assertThat(exact.scopeSha256()).isEqualTo(source.scopeSha256());
        var member = new DatasetExternalMediaManifest.DeclaredMember("actual-import", stage.id(), stage.updatedAt(),
                profile.name(), UUID.fromString(revision.incarnationId()), revision.revision(), path, exact,
                source.contentSha256(), 0, source.bytes());
        var name = catalog + ".default." + table;
        // A wrong publication UUID must not acquire managed custody even for identical authorized bytes.
        create(processes, "wrong_managed_ref", definition(name, original.version(), horizon, member,
                UUID.randomUUID()));
        var denied = processes.executeSql("ALTER TRAINING DATASET spec_catalog.default.wrong_managed_ref"
                + " PUBLISH VERSION 1", ResultProtocol.GRPC_TLS);
        assertThat(denied.exitCode()).isNotZero();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM training_dataset_external_media_roots
                WHERE tenant_id=? AND catalog_name='spec_catalog' AND schema_name='default'
                  AND dataset_name='wrong_managed_ref' AND version=1
                """)) {
            query.setString(1, ProcessSecurityAuthority.TENANT);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
        create(processes, "managed_stage_dataset", definition(name, original.version(), horizon, member,
                reference.publicationId()));
        processes.query("ALTER TRAINING DATASET spec_catalog.default.managed_stage_dataset PUBLISH VERSION 1",
                ResultProtocol.GRPC_TLS);
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        String route = "/v1/training-datasets/spec_catalog/default/managed_stage_dataset/versions/1";
        var status = api.get(route);
        String manifest = status.required("manifestSha256").asText();
        String mediaRoot = api.get(route + "/external-media?manifestSha256=" + manifest)
                .required("mediaRootSha256").asText();
        processes.verifyInstalledManagedStageMedia("raw", "managed_stage_dataset", manifest, mediaRoot);

        // A review is independent of the source import, and the corrected artifact remains a separately retained
        // Stage object: only the actual original Native importer result claims the managed publication UUID.
        UUID annotation = UUID.randomUUID();
        UUID submission = UUID.randomUUID();
        UUID approval = UUID.randomUUID();
        String annotationSha = Sha256Digests.sha256Hex("correct-first-byte");
        var target = JsonMapperFactory.create().createObjectNode().put("manifestSha256", manifest)
                .put("mediaRootSha256", mediaRoot).put("memberId", member.memberId()).put("offset", member.offset())
                .put("length", member.length()).put("taxonomySha256", "8".repeat(64));
        String annotationPath = route + "/external-media/annotation-events";
        var authored = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + processes.coordinatorPort()
                + annotationPath)).timeout(Duration.ofSeconds(30))
                .header("Authorization", processes.insertedFixtureAuthentication().authorizationHeader())
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(
                        annotation(annotation, submission, null, "SUBMIT", annotationSha, target).toString()))
                .build();
        var submitted = HttpClient.newHttpClient().send(authored, HttpResponse.BodyHandlers.ofString());
        assertThat(submitted.statusCode()).as(submitted.body()).isEqualTo(200);
        api.json("POST", annotationPath, annotation(annotation, approval, submission, "APPROVE", annotationSha, target));
        var bytes = storage.objects().getObjectAsBytes(r -> r.bucket(storage.managedBucket()).key(source.key())
                .versionId(source.version())).asByteArray();
        assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(source.contentSha256());
        bytes[0] ^= 1;
        String outputPath = "derived-" + UUID.randomUUID() + ".bin";
        var uploaded = storage.objects().putObject(r -> r.bucket(storage.managedBucket()).key(location.key(outputPath))
                .serverSideEncryption("AES256"), RequestBody.fromBytes(bytes));
        storage.objects().putObjectRetention(r -> r.bucket(storage.managedBucket()).key(location.key(outputPath))
                .versionId(uploaded.versionId()).retention(lock -> lock.mode("COMPLIANCE")
                        .retainUntilDate(horizon.plusSeconds(60))));
        var outputHead = storage.objects().headObject(r -> r.bucket(storage.managedBucket())
                .key(location.key(outputPath)).versionId(uploaded.versionId()));
        assertThat(outputHead.serverSideEncryptionAsString()).isEqualTo("AES256");
        assertThat(outputHead.objectLockModeAsString()).isEqualTo("COMPLIANCE");
        assertThat(outputHead.objectLockRetainUntilDate()).isAfter(horizon);
        var corrected = new DatasetExternalMediaManifest.DeclaredMember("derived-output", stage.id(),
                stage.updatedAt(), profile.name(), UUID.fromString(revision.incarnationId()), revision.revision(),
                outputPath, location.exactRevision(outputPath, uploaded.versionId(), bytes.length),
                Sha256Digests.sha256Hex(bytes), 0, bytes.length);
        var correctedDef = definition(name, original.version(), horizon, corrected, null);
        var recipe = correctedDef.putObject("external_media_derivation").put("programVersion", "first-byte-v1")
                .put("programSha256", "1".repeat(64)).put("parametersSha256", "2".repeat(64))
                .putNull("modelSha256").putNull("supersedes")
                .put("outputSchemaSha256", status.required("schemaSha256").asText());
        recipe.putObject("outputMembers").put(corrected.memberId(), corrected.objectSha256());
        recipe.putObject("original").put("catalog", "spec_catalog").put("schema", "default")
                .put("dataset", "managed_stage_dataset").put("version", 1).put("manifestSha256", manifest)
                .put("mediaRootSha256", mediaRoot);
        recipe.putArray("annotationApprovals").addObject().put("annotationId", annotation.toString())
                .put("eventId", approval.toString()).put("annotationSha256", annotationSha);
        create(processes, "managed_stage_derived", correctedDef);
        processes.query("ALTER TRAINING DATASET spec_catalog.default.managed_stage_derived PUBLISH VERSION 1",
                ResultProtocol.GRPC_TLS);
        String derivedRoute = "/v1/training-datasets/spec_catalog/default/managed_stage_derived/versions/1";
        String derivedManifest = api.get(derivedRoute).required("manifestSha256").asText();
        String derivedRoot = api.get(derivedRoute + "/external-media?manifestSha256=" + derivedManifest)
                .required("mediaRootSha256").asText();
        processes.verifyInstalledManagedStageMedia("derived", "managed_stage_derived", derivedManifest, derivedRoot);
        api.json("POST", annotationPath, annotation(annotation, UUID.randomUUID(), approval, "WITHDRAW",
                annotationSha, target));
        int beforeDenied = storage.managedQualificationRequests();
        processes.verifyInstalledManagedStageMedia("deny", "managed_stage_derived", derivedManifest, derivedRoot);
        assertThat(storage.managedQualificationRequests()).isEqualTo(beforeDenied);
        processes.verifyInstalledManagedStageMedia("raw", "managed_stage_dataset", manifest, mediaRoot);
        byte[] deeper = bytes.clone();
        deeper[1] ^= 1;
        String nestedPath = "recursive-" + UUID.randomUUID() + ".bin";
        var nestedUpload = storage.objects().putObject(r -> r.bucket(storage.managedBucket()).key(location.key(nestedPath))
                .serverSideEncryption("AES256"), RequestBody.fromBytes(deeper));
        storage.objects().putObjectRetention(r -> r.bucket(storage.managedBucket()).key(location.key(nestedPath))
                .versionId(nestedUpload.versionId()).retention(lock -> lock.mode("COMPLIANCE")
                        .retainUntilDate(horizon.plusSeconds(60))));
        var nested = new DatasetExternalMediaManifest.DeclaredMember("recursive-derived-output", stage.id(),
                stage.updatedAt(), profile.name(), UUID.fromString(revision.incarnationId()), revision.revision(),
                nestedPath, location.exactRevision(nestedPath, nestedUpload.versionId(), deeper.length),
                Sha256Digests.sha256Hex(deeper), 0, deeper.length);
        verifyManagedPaged(processes, storage, horizon, name, original.version(), member,
                reference.publicationId(), corrected, nested);
    }

    private static void verifyManagedPaged(IndependentLocalProcesses processes, IndependentStageStorage storage,
            Instant horizon, String originalTable, long originalSnapshot,
            DatasetExternalMediaManifest.DeclaredMember member, UUID publication,
            DatasetExternalMediaManifest.DeclaredMember corrected, DatasetExternalMediaManifest.DeclaredMember nested)
            throws Exception {
        var mapper = JsonMapperFactory.create();
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        String inputName = "managed_stage_paged";
        String inputPath = "/v1/training-datasets/spec_catalog/default/" + inputName + "/versions/1";
        var actual = new DatasetExternalMediaManifest.Declaration(List.of(member),
                Map.of(member.memberId(), publication));
        var inputHeader = singlePage(actual);
        var input = definition(originalTable, originalSnapshot, horizon, member, publication);
        input.set("external_media", mapper.valueToTree(inputHeader));
        create(processes, inputName, input);
        processes.verifyInstalledManagedStageMedia("paged_publish", inputName,
                mapper.writeValueAsString(inputHeader), mapper.writeValueAsString(List.of(actual)));
        var inputStatus = api.get(inputPath);
        String inputManifest = inputStatus.required("manifestSha256").asText();
        String inputRoot = api.get(inputPath + "/external-media?manifestSha256=" + inputManifest)
                .required("mediaRootSha256").asText();
        processes.verifyInstalledManagedStageMedia("paged_raw", inputName, inputManifest, inputRoot);
        UUID annotationId = UUID.randomUUID();
        UUID submit = UUID.randomUUID();
        UUID approve = UUID.randomUUID();
        String annotationSha = Sha256Digests.sha256Hex("correct-original-managed-paged-byte");
        var target = mapper.createObjectNode().put("manifestSha256", inputManifest)
                .put("mediaRootSha256", inputRoot).put("memberId", member.memberId()).put("offset", member.offset())
                .put("length", member.length()).put("taxonomySha256", "8".repeat(64));
        String annotationPath = inputPath + "/external-media/annotation-events";
        var authored = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + processes.coordinatorPort()
                + annotationPath)).timeout(Duration.ofSeconds(30))
                .header("Authorization", processes.insertedFixtureAuthentication().authorizationHeader())
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(
                        annotation(annotationId, submit, null, "SUBMIT", annotationSha, target).toString())).build();
        var submitted = HttpClient.newHttpClient().send(authored, HttpResponse.BodyHandlers.ofString());
        assertThat(submitted.statusCode()).as(submitted.body()).isEqualTo(200);
        api.json("POST", annotationPath, annotation(annotationId, approve, submit, "APPROVE", annotationSha, target));
        // Independent retained Iceberg label table. No managed copy assertion on output.
        String outTable = "spec_catalog.default.managed_paged_labels";
        processes.command("CREATE TABLE " + outTable + " (id BIGINT)", ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + outTable + " VALUES (1)", ResultProtocol.GRPC_TLS);
        long snapshot;
        try (var c = processes.openJdbc(); var q = c.createStatement();
                var rows = q.executeQuery("SELECT snapshot_id FROM " + outTable + "$refs WHERE name='main'")) {
            assertThat(rows.next()).isTrue();
            snapshot = rows.getLong(1);
            assertThat(rows.next()).isFalse();
        }
        var output = new DatasetExternalMediaManifest.Declaration(List.of(corrected));
        var outputHeader = singlePage(output);
        String outputName = "managed_stage_paged_derived";
        String outputPath = "/v1/training-datasets/spec_catalog/default/" + outputName + "/versions/1";
        var definition = definition(outTable, snapshot, horizon, corrected, null);
        definition.set("external_media", mapper.valueToTree(outputHeader));
        var recipe = definition.putObject("external_media_derivation").put("programVersion", "first-byte-paged-v1")
                .put("programSha256", "3".repeat(64)).put("parametersSha256", "4".repeat(64))
                .putNull("modelSha256").putNull("supersedes")
                .put("outputSchemaSha256", inputStatus.required("schemaSha256").asText());
        recipe.set("outputDeclaration", mapper.valueToTree(outputHeader));
        recipe.putObject("original").put("catalog", "spec_catalog").put("schema", "default")
                .put("dataset", inputName).put("version", 1).put("manifestSha256", inputManifest)
                .put("mediaRootSha256", inputRoot);
        recipe.putArray("annotationApprovals").addObject().put("annotationId", annotationId.toString())
                .put("eventId", approve.toString()).put("annotationSha256", annotationSha);
        create(processes, outputName, definition);
        processes.verifyInstalledManagedStageMedia("paged_publish", outputName,
                mapper.writeValueAsString(outputHeader), mapper.writeValueAsString(List.of(output)));
        String outputManifest = api.get(outputPath).required("manifestSha256").asText();
        String outputRoot = api.get(outputPath + "/external-media?manifestSha256=" + outputManifest)
                .required("mediaRootSha256").asText();
        assertThat(outputRoot).isNotEqualTo(inputRoot);
        processes.command("INSERT INTO " + outTable + " VALUES (2)", ResultProtocol.GRPC_TLS);
        processes.verifyInstalledManagedStageMedia("paged_derived", outputName, outputManifest, outputRoot);
        IndependentDerivedStageMediaE2ETest.requireBoundFlight(processes, api, outputPath, outputManifest, List.of(1L));
        var unsupported = definition.deepCopy();
        ((ObjectNode) unsupported.required("external_media_derivation")).putObject("supersedes")
                .put("catalog", "spec_catalog").put("schema", "default").put("dataset", outputName).put("version", 1)
                .put("manifestSha256", outputManifest).put("mediaRootSha256", outputRoot);
        processes.query("CREATE TRAINING DATASET spec_catalog.default." + outputName + " VERSION 2 AS '"
                + unsupported.toString().replace("'", "''") + "'", ResultProtocol.GRPC_TLS);
        processes.verifyInstalledManagedStageMedia("paged_append_v2", outputName,
                mapper.writeValueAsString(outputHeader), mapper.writeValueAsString(List.of(output)));
        var unsupportedResult = processes.executeSql("ALTER TRAINING DATASET spec_catalog.default." + outputName
                + " PUBLISH VERSION 2", ResultProtocol.GRPC_TLS);
        assertThat(unsupportedResult.exitCode()).isNotZero();
        assertThat(api.get(outputPath.replace("/versions/1", "/versions/2")).required("state").asText())
                .isNotEqualTo("PUBLISHED");
        var recursive = verifyManagedRecursive(processes, horizon, outputPath, outputManifest, outputRoot, nested);
        var recursiveOpened = api.json("POST", recursive.path() + "/open-snapshot",
                mapper.createObjectNode().put("manifestSha256", recursive.manifest()));
        String recursiveRead = recursiveOpened.required("readId").asText();
        var opened = api.json("POST", outputPath + "/open-snapshot",
                mapper.createObjectNode().put("manifestSha256", outputManifest));
        String readId = opened.required("readId").asText();
        String subject = org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority.subjectSha256(
                processes.authenticatedFixtureActor());
        IndependentDerivedStageMediaE2ETest.requireBoundReadRow(processes, readId, subject, "ACTIVE");
        IndependentDerivedStageMediaE2ETest.requireBoundReadRow(processes, recursiveRead, subject, "ACTIVE");
        api.json("POST", annotationPath,
                annotation(annotationId, UUID.randomUUID(), approve, "WITHDRAW", annotationSha, target));
        org.awaitility.Awaitility.await("original managed paged approval withdrawal drains its descendant")
                .atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                    IndependentDerivedStageMediaE2ETest.requireBoundReadRow(processes, readId, subject, "DRAINED");
                    IndependentDerivedStageMediaE2ETest.requireBoundReadRow(processes, recursiveRead, subject, "DRAINED");
                });
        int before = storage.managedQualificationRequests();
        processes.verifyInstalledManagedStageMedia("paged_deny", outputName, outputManifest, outputRoot);
        processes.verifyInstalledManagedStageMedia("recursive_paged_deny", recursive.name(),
                recursive.manifest(), recursive.root());
        assertThat(storage.managedQualificationRequests()).isEqualTo(before);
    }

    private record RecursiveManagedOutput(String name, String path, String manifest, String root) {}

    private static RecursiveManagedOutput verifyManagedRecursive(IndependentLocalProcesses processes, Instant horizon,
            String sourcePath, String sourceManifest, String sourceRoot, DatasetExternalMediaManifest.DeclaredMember nested)
            throws Exception {
        var mapper = JsonMapperFactory.create();
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        String table = "spec_catalog.default.managed_recursive_labels";
        processes.command("CREATE TABLE " + table + " (id BIGINT)", ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + table + " VALUES (3)", ResultProtocol.GRPC_TLS);
        long snapshot;
        try (var c = processes.openJdbc(); var q = c.createStatement();
                var rows = q.executeQuery("SELECT snapshot_id FROM " + table + "$refs WHERE name='main'")) {
            assertThat(rows.next()).isTrue();
            snapshot = rows.getLong(1);
            assertThat(rows.next()).isFalse();
        }
        var output = new DatasetExternalMediaManifest.Declaration(List.of(nested));
        var header = singlePage(output);
        String name = "managed_stage_recursive_derived";
        String path = "/v1/training-datasets/spec_catalog/default/" + name + "/versions/1";
        var definition = definition(table, snapshot, horizon, nested, null);
        definition.put("source_query", "SELECT id FROM " + table);
        definition.set("external_media", mapper.valueToTree(header));
        var recipe = definition.putObject("external_media_derivation").put("programVersion", "second-byte-paged-v1")
                .put("programSha256", "5".repeat(64)).put("parametersSha256", "6".repeat(64))
                .putNull("modelSha256").putNull("supersedes")
                .put("outputSchemaSha256", api.get(sourcePath).required("schemaSha256").asText());
        recipe.set("outputDeclaration", mapper.valueToTree(header));
        recipe.putObject("original").put("catalog", "spec_catalog").put("schema", "default")
                .put("dataset", "managed_stage_paged_derived").put("version", 1)
                .put("manifestSha256", sourceManifest).put("mediaRootSha256", sourceRoot);
        create(processes, name, definition);
        processes.verifyInstalledManagedStageMedia("paged_publish", name,
                mapper.writeValueAsString(header), mapper.writeValueAsString(List.of(output)));
        String manifest = api.get(path).required("manifestSha256").asText();
        String root = api.get(path + "/external-media?manifestSha256=" + manifest).required("mediaRootSha256").asText();
        assertThat(root).isNotEqualTo(sourceRoot);
        processes.command("INSERT INTO " + table + " VALUES (4)", ResultProtocol.GRPC_TLS);
        processes.verifyInstalledManagedStageMedia("recursive_paged_read", name, manifest, root);
        IndependentDerivedStageMediaE2ETest.requireBoundFlight(processes, api, path, manifest, List.of(3L));
        return new RecursiveManagedOutput(name, path, manifest, root);
    }

    private static DatasetMediaPageDeclaration.Header singlePage(DatasetExternalMediaManifest.Declaration declaration) {
        var page = new DatasetMediaPageDeclaration.Page(0, declaration, List.of());
        return new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 1,
                DatasetMediaPageDeclaration.leafSha256(0, 1, page.canonicalWire()));
    }

    private static ObjectNode annotation(UUID annotation, UUID event, UUID predecessor, String action,
            String digest, JsonNode target) {
        var value = JsonMapperFactory.create().createObjectNode().put("annotationId", annotation.toString())
                .put("eventId", event.toString()).put("action", action).put("annotationSha256", digest);
        if (predecessor == null) {
            value.putNull("predecessor");
        } else {
            value.put("predecessor", predecessor.toString());
        }
        value.set("target", target);
        return value;
    }

    private static ObjectNode definition(String table, long snapshot, Instant horizon,
            DatasetExternalMediaManifest.DeclaredMember member, UUID actualPublicationId) {
        var result = JsonMapperFactory.create().createObjectNode().put("source_query",
                "SELECT CAST(1 AS BIGINT) AS id FROM " + table)
                .put("read_strategy", "SNAPSHOT").put("retention_until_epoch_ms", horizon.toEpochMilli());
        result.putObject("source_snapshots").put(table, Long.toString(snapshot));
        result.putObject("schema").put("id", "BIGINT");
        result.putArray("lineage").add(table);
        result.set("external_media", JsonMapperFactory.create().valueToTree(
                new DatasetExternalMediaManifest.Declaration(List.of(member),
                        actualPublicationId == null ? Map.of() : Map.of(member.memberId(), actualPublicationId))));
        return result;
    }

    private static void create(IndependentLocalProcesses processes, String name, ObjectNode definition)
            throws Exception {
        processes.query("CREATE TRAINING DATASET spec_catalog.default." + name + " VERSION 1 AS '"
                + definition.toString().replace("'", "''") + "'", ResultProtocol.GRPC_TLS);
    }
}
