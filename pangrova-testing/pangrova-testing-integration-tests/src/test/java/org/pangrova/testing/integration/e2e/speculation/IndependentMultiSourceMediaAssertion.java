package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Extends the observed signed three-format physical vector; no new release fixture or authority. */
final class IndependentMultiSourceMediaAssertion {
    private static final String NAME = "spec_catalog.default.multi_external_media";
    private static final String API = "/v1/training-datasets/spec_catalog/default/multi_external_media/versions/1";
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;

    private IndependentMultiSourceMediaAssertion() {}

    static void verify(IndependentLocalProcesses processes, Map<String, String> snapshots, List<Long> expected)
            throws Exception {
        try (var storage = IndependentStageStorage.retainedMedia()) {
            var db = processes.metadataDataSource();
            var profiles = new JdbcStorageProfileRegistry(db);
            assertThat(profiles.createIfAbsent(storage.sourceProfile())).isTrue();
            var grants = new JdbcGrantStore(db);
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
            var first = IndependentDerivedStageMediaE2ETest.retained(
                    storage, stage, profile, horizon.plusSeconds(60), "camera", "original-camera");
            var second = IndependentDerivedStageMediaE2ETest.retained(
                    storage, stage, profile, horizon.plusSeconds(60), "labels", "original-labels");
            var sources = snapshots.keySet().stream().sorted().toList();
            var mapper = JsonMapperFactory.shared();
            var definition = mapper.createObjectNode().put("source_query", sources.stream()
                    .map(source -> "SELECT id FROM " + source).collect(java.util.stream.Collectors.joining(" UNION ALL ")))
                    .put("retention_until_epoch_ms", horizon.toEpochMilli()).put("read_strategy", "SNAPSHOT");
            definition.set("source_snapshots", mapper.valueToTree(snapshots));
            definition.set("source_consistency", DatasetSourceConsistencyEvidence.reference(
                    definition.path("source_snapshots"), org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                            mapper.writeValueAsString(new java.util.TreeMap<>(snapshots)))));
            definition.putObject("schema").put("id", "BIGINT");
            definition.set("lineage", mapper.valueToTree(sources));
            definition.set("external_media", mapper.valueToTree(
                    new DatasetExternalMediaManifest.Declaration(List.of(first, second))));
            var association = definition.putObject("external_media_sources").put("camera", sources.get(0))
                    .put("labels", sources.get(1));
            association.put("labels", "absent.raw.source");
            assertThatThrownBy(() -> processes.query(create(definition.toString()), FLIGHT))
                    .hasMessageContaining("exact declared source vector");
            association.put("labels", sources.get(1));
            processes.query(create(definition.toString()), FLIGHT);
            processes.query("ALTER TRAINING DATASET " + NAME + " PUBLISH VERSION 1", FLIGHT);
            var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
            String manifest = api.get(API).required("manifestSha256").asText();
            var media = api.get(API + "/external-media?manifestSha256=" + manifest);
            String root = media.required("mediaRootSha256").asText();
            assertThat(media.required("members").get(0).required("sourceId").asText()).isEqualTo(sources.get(0));
            assertThat(media.required("members").get(1).required("sourceId").asText()).isEqualTo(sources.get(1));
            for (String source : sources.subList(0, 2)) grantSource(grants, source);
            int beforeDenied = storage.retainedMediaRequests();
            assertThat(readerMetadata(processes, manifest).statusCode()).isEqualTo(403);
            assertThat(storage.retainedMediaRequests()).isEqualTo(beforeDenied);
            grantSource(grants, sources.get(2));
            org.awaitility.Awaitility.await("all independent source permissions become current")
                    .atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                        var allowed = readerMetadata(processes, manifest);
                        assertThat(allowed.statusCode()).isEqualTo(200);
                        assertThat(mapper.readTree(allowed.body()).required("mediaRootSha256").asText()).isEqualTo(root);
                    });
            String rows = mapper.writeValueAsString(expected);
            processes.verifyInstalledMultiSourceMedia(manifest, root, rows);
            processes.restartQueryCoordinator();
            processes.verifyInstalledMultiSourceMedia(manifest, root, rows);
            verifyPaged(processes, storage, stage, profile, definition, sources, grants, rows);
            storage.requireRetainedMediaTraffic();
        }
    }

    private static void verifyPaged(IndependentLocalProcesses processes, IndependentStageStorage storage,
            org.pangrova.file.api.space.FileSpace stage, org.pangrova.file.api.profile.StorageProfileRevision profile,
            com.fasterxml.jackson.databind.node.ObjectNode inline, List<String> sources, JdbcGrantStore grants,
            String expectedRows) throws Exception {
        var mapper = JsonMapperFactory.shared();
        var name = "spec_catalog.default.paged_multi_external_media";
        var path = "/v1/training-datasets/spec_catalog/default/paged_multi_external_media/versions/1";
        var horizon = Instant.now().plus(Duration.ofMinutes(15));
        var members = new java.util.ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
        for (int i = 0; i < 9; i++) {
            String id = "clip-%02d".formatted(i);
            members.add(IndependentDerivedStageMediaE2ETest.retained(
                    storage, stage, profile, horizon.plusSeconds(60), id, "original-" + id));
        }
        var first = pagedDeclaration(members.subList(0, 8), sources.get(0));
        var second = pagedDeclaration(members.subList(8, 9), sources.get(1));
        String a = DatasetMediaPageDeclaration.leafSha256(0, 8, first.canonicalWire());
        String b = DatasetMediaPageDeclaration.leafSha256(1, 1, second.canonicalWire());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 9,
                DatasetMediaPageDeclaration.combine(a, b));
        var definition = inline.deepCopy();
        definition.remove("external_media_sources");
        definition.put("retention_until_epoch_ms", horizon.toEpochMilli());
        definition.set("external_media", mapper.valueToTree(header));
        processes.query("CREATE TRAINING DATASET " + name + " VERSION 1 AS '"
                + definition.toString().replace("'", "''") + "'", FLIGHT);
        String declarations = mapper.writeValueAsString(List.of(first.declaration(), second.declaration()));
        processes.verifyInstalledPagedMultiSourceMedia("publish", mapper.writeValueAsString(header),
                declarations, expectedRows);
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        String manifest = api.get(path).required("manifestSha256").asText();
        String root = api.get(path + "/external-media?manifestSha256=" + manifest).required("mediaRootSha256").asText();
        var third = sources.get(2).split("\\.");
        var grant = grants.listGrantsForRoles(java.util.Set.of("spec_target_insert")).stream()
                .filter(value -> value.privilege() == Privilege.SELECT && "TABLE".equals(value.objectType())
                        && third[0].equals(value.catalog()) && third[1].equals(value.schema())
                        && third[2].equals(value.table()))
                .findFirst().orElseThrow();
        assertThat(grants.revokeGrant(grant.id())).isTrue();
        int deniedBefore = storage.retainedMediaRequests();
        try {
            org.awaitility.Awaitility.await("paged label-only source withdrawal becomes current")
                    .atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(readerMetadata(processes, path, manifest).statusCode()).isEqualTo(403));
            assertThat(storage.retainedMediaRequests()).isEqualTo(deniedBefore);
        } finally {
            grantSource(grants, sources.get(2));
        }
        org.awaitility.Awaitility.await("paged independent source grant is restored")
                .atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(readerMetadata(processes, path, manifest).statusCode()).isEqualTo(200));
        processes.verifyInstalledPagedMultiSourceMedia("read", manifest, root, expectedRows);
        processes.restartQueryCoordinator();
        processes.verifyInstalledPagedMultiSourceMedia("read", manifest, root, expectedRows);
    }

    private static DatasetMediaPageDeclaration.Page pagedDeclaration(
            List<DatasetExternalMediaManifest.DeclaredMember> members, String source) {
        int ordinal = members.size() == 8 ? 0 : 1;
        var mapping = members.stream().collect(java.util.stream.Collectors.toMap(
                DatasetExternalMediaManifest.DeclaredMember::memberId, ignored -> source));
        return new DatasetMediaPageDeclaration.Page(ordinal,
                new DatasetExternalMediaManifest.Declaration(members, Map.of(), mapping), List.of());
    }

    private static void grantSource(JdbcGrantStore grants, String source) {
        var parts = source.split("\\.");
        grants.addGrant(PrivilegeGrant.of("spec_target_insert", Privilege.SELECT, "TABLE",
                parts[0], parts[1], parts[2], null));
    }

    private static java.net.http.HttpResponse<String> readerMetadata(
            IndependentLocalProcesses processes, String manifest) throws Exception {
        return readerMetadata(processes, API, manifest);
    }

    private static java.net.http.HttpResponse<String> readerMetadata(
            IndependentLocalProcesses processes, String path, String manifest) throws Exception {
        var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(
                "http://127.0.0.1:" + processes.coordinatorPort()
                        + path + "/external-media?manifestSha256=" + manifest))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", processes.insertedFixtureAuthentication().authorizationHeader())
                .header("Accept", "application/json").GET().build();
        return java.net.http.HttpClient.newHttpClient().send(request,
                java.net.http.HttpResponse.BodyHandlers.ofString());
    }

    private static String create(String definition) {
        return "CREATE TRAINING DATASET " + NAME + " VERSION 1 AS '" + definition.replace("'", "''") + "'";
    }
}
