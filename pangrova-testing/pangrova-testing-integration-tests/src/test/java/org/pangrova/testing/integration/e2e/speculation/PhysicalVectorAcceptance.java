package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.transport.client.ResultSchemaIdentity;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Test-only physical vector replay and public verification. */
final class PhysicalVectorAcceptance {
    private PhysicalVectorAcceptance() {}

    static List<String> arguments(Path root, LocalRuntimeArtifacts artifacts, String source, String cohort,
            String manifest, String plan, List<Long> verified, byte[] inventory) throws Exception {
        var mapper = JsonMapperFactory.shared();
        var role = TrustedReleaseRole.DATASET_PHYSICAL_VECTOR;
        var report = Files.write(root.resolve("private-replay.json"), mapper.writeValueAsBytes(Map.of(
                "manifest", manifest, "plan", plan, "rows", verified, "cohort", cohort,
                "roles", artifacts.manifestSha256())));
        return LocalReleaseEvidence.DATASET.signedArguments(root, artifacts, source, cohort,
                Map.of(role, report), inventory);
    }

    static void verify(IndependentLocalProcesses processes, String manifest, String plan,
            List<String> starts, List<Long> expected) throws Exception {
        var id = new DatasetVersionId("spec_catalog", "default", "mixed_physical_dataset", 1);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var datasets = client.trainingDatasets();
            var status = datasets.versionStatus(id);
            assertThat(status.manifestSha256()).isEqualTo(manifest);
            assertThat(status.physicalRead()).isNotNull();
            assertThat(status.physicalRead().planSha256()).isEqualTo(plan);
            var pages = datasets.iteratePhysicalMembers(status, null, 1, Duration.ofMinutes(2));
            var actual = new ArrayList<Long>();
            var tokens = new ArrayList<String>();
            while (pages.hasNext()) {
                var page = pages.next();
                assertThat(page.members()).hasSize(1);
                var member = page.members().get(0);
                tokens.add(member.token());
                assertThat(tokens.size()).isLessThanOrEqualTo(starts.size());
                for (int attempts = 0; !member.exhausted(); attempts++) {
                    assertThat(attempts).isLessThan(16);
                    var draft = new Draft();
                    var result = datasets.readPhysicalPage(status, member, List.of("id"), 1, draft,
                            Duration.ofMinutes(1));
                    assertThat(result.rowCount()).isEqualTo(draft.rows.size());
                    if (actual.isEmpty() && !draft.rows.isEmpty()) {
                        // Discard uncommitted work and replay the exact same application checkpoint.
                        var replay = new Draft();
                        assertThat(datasets.readPhysicalPage(status, member, List.of("id"), 1, replay,
                                Duration.ofMinutes(1))).isEqualTo(result);
                        assertThat(replay.rows).isEqualTo(draft.rows);
                    }
                    actual.addAll(draft.rows);
                    member = result.checkpoint();
                }
            }
            assertThat(tokens).isEqualTo(starts);
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            org.slf4j.LoggerFactory.getLogger(PhysicalVectorAcceptance.class)
                    .info("Public Dataset plan={} members={} rows={}", plan, tokens.size(), actual);
        }
    }

    private static final class Draft implements DatasetClient.PhysicalPageDraft {
        private final List<Long> rows = new ArrayList<>();

        @Override public void schema(List<ColumnDescriptor> projection, ResultSchemaIdentity identity) {
            assertThat(projection).extracting(ColumnDescriptor::name).containsExactly("id");
            assertThat(identity).isNotNull();
        }

        @Override public void append(Object[] projectedRow) {
            assertThat(projectedRow).hasSize(1);
            rows.add((Long) projectedRow[0]);
        }
    }
}
