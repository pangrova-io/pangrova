package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.crypto.Sha256Digests;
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
            var memberRows = new java.util.HashMap<String, List<Long>>();
            while (pages.hasNext()) {
                var page = pages.next();
                assertThat(page.members()).hasSize(1);
                var member = page.members().get(0);
                tokens.add(member.token());
                var ordered = new ArrayList<Long>();
                memberRows.put(member.token(), ordered);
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
                    ordered.addAll(draft.rows);
                    member = result.checkpoint();
                }
            }
            assertThat(tokens).isEqualTo(starts);
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            verifyCli(processes, status, starts, memberRows);
            org.slf4j.LoggerFactory.getLogger(PhysicalVectorAcceptance.class)
                    .info("Public Dataset plan={} members={} rows={}", plan, tokens.size(), actual);
        }
    }

    private static void verifyCli(IndependentLocalProcesses processes, DatasetVersionStatus status,
            List<String> starts, Map<String, List<Long>> rows) throws Exception {
        var base = List.of("--dataset-catalog", status.id().catalog(), "--dataset-schema", status.id().schema(),
                "--dataset-name", status.id().name(), "--dataset-version", Long.toString(status.id().version()),
                "--query-timeout", "90s");
        var discovered = new ArrayList<String>();
        String after = null;
        do {
            assertThat(discovered.size()).isLessThan(starts.size());
            var options = new ArrayList<>(base);
            options.addAll(List.of("--dataset-action", "physical-members", "--dataset-member-limit", "2"));
            if (after != null) options.addAll(List.of("--dataset-member-after", after));
            Path metadata = processes.cliReceiptOutput(options, false);
            var page = JsonMapperFactory.reader().readTree(Files.readAllBytes(metadata));
            assertThat(page.path("manifestSha256").asText()).isEqualTo(status.manifestSha256());
            assertThat(page.path("planSha256").asText()).isEqualTo(status.physicalRead().planSha256());
            assertThat(page.path("starts").size()).isBetween(1, 2);
            for (var token : page.path("starts")) {
                String start = token.asText();
                assertThat(start).isEqualTo(starts.get(discovered.size()));
                discovered.add(start);
                var actual = readCliMember(processes, base, metadata, start, status);
                assertThat(actual).containsExactlyElementsOf(rows.get(start));
            }
            after = page.required("nextAfter").textValue();
            if (after != null) assertThat(after).isEqualTo(discovered.get(discovered.size() - 1));
        } while (after != null);
        assertThat(discovered).containsExactlyElementsOf(starts);
    }

    private static List<Long> readCliMember(IndependentLocalProcesses processes, List<String> base,
            Path metadata, String start, DatasetVersionStatus status) throws Exception {
        var previous = DatasetPhysicalCheckpoint.fromToken(start);
        var values = new ArrayList<Long>();
        int limit = Math.min(2, status.physicalRead().maxPageRows());
        Path cursor = null;
        for (int attempt = 0; !previous.exhausted(); attempt++) {
            assertThat(attempt).isLessThan(16);
            String name = metadata.getFileName() + "-" + previous.memberId() + "-" + attempt;
            Path output = metadata.resolveSibling(name + ".arrow");
            Path candidate = metadata.resolveSibling(name + ".json");
            var options = new ArrayList<>(base);
            options.addAll(List.of("--dataset-action", "physical-page", "--dataset-member", start,
                    "--dataset-columns", "[\"id\"]", "--dataset-page-rows", Integer.toString(limit),
                    "--dataset-output", output.toString(), "--dataset-checkpoint-out", candidate.toString()));
            if (cursor != null) options.addAll(List.of("--dataset-checkpoint-in", cursor.toString()));
            var receipt = processes.cliReceipt(options, true);
            assertThat(receipt.path("manifestSha256").asText()).isEqualTo(status.manifestSha256());
            assertThat(receipt.path("sha256").asText()).isEqualTo(Sha256Digests.sha256Hex(Files.readAllBytes(output)));
            var saved = Files.readAllBytes(candidate);
            assertThat(receipt.path("checkpointSha256").asText()).isEqualTo(Sha256Digests.sha256Hex(saved));
            var next = DatasetPhysicalCheckpoint.fromToken(
                    JsonMapperFactory.reader().readTree(saved).required("token").textValue());
            assertThat(next.planSha256()).isEqualTo(previous.planSha256());
            assertThat(next.memberId()).isEqualTo(previous.memberId());
            int count = appendPage(output, values);
            assertThat(receipt.path("observedRows").asInt()).isEqualTo(count);
            assertThat(count).isBetween(0, limit);
            assertThat(next.exhausted()).isEqualTo(count < limit);
            if (count > 0) assertThat(next.confirmedPosition()).isGreaterThan(previous.confirmedPosition());
            else assertThat(next.confirmedPosition()).isEqualTo(previous.confirmedPosition());
            cursor = candidate;
            previous = next;
        }
        return values;
    }

    private static int appendPage(Path output, List<Long> values) throws Exception {
        int before = values.size();
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
             var input = Files.newInputStream(output);
             var ipc = new ArrowStreamReader(input, allocator)) {
            var root = ipc.getVectorSchemaRoot();
            assertThat(root.getFieldVectors()).hasSize(1);
            assertThat(root.getVector(0).getName()).isEqualTo("id");
            assertThat(root.getSchema().getFields().get(0).getMetadata()).doesNotContainKey("pangrova:result:ordinal");
            while (ipc.loadNextBatch()) {
                for (int i = 0; i < root.getRowCount(); i++) {
                    values.add((Long) root.getVector(0).getObject(i));
                }
            }
            assertThat(input.read()).isEqualTo(-1);
        }
        return values.size() - before;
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
