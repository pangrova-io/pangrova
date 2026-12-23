package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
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
            storage.requireRetainedMediaTraffic();
        }
    }

    private static void grantSource(JdbcGrantStore grants, String source) {
        var parts = source.split("\\.");
        grants.addGrant(PrivilegeGrant.of("spec_target_insert", Privilege.SELECT, "TABLE",
                parts[0], parts[1], parts[2], null));
    }

    private static java.net.http.HttpResponse<String> readerMetadata(
            IndependentLocalProcesses processes, String manifest) throws Exception {
        var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(
                "http://127.0.0.1:" + processes.coordinatorPort()
                        + API + "/external-media?manifestSha256=" + manifest))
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
