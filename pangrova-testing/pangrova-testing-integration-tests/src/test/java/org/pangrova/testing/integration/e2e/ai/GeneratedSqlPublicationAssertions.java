package org.pangrova.testing.integration.e2e.ai;

import com.google.protobuf.ByteString;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.metastore.client.GeneratedWorkReader;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Reads only terminal metadata produced by the actual SQL/queue/Native path; never submits work. */
public final class GeneratedSqlPublicationAssertions {
    private GeneratedSqlPublicationAssertions() {}

    public record PublicationReceipt(String snapshot, String commitFingerprint, long totalBytes,
            String manifestDigest, Set<String> workerIncarnations) {}

    /** Exact original receipt for a public derived Dataset; no fixture-created metadata. */
    public record NativeReceipt(String artifactId, String generation, String sourceId, String sourceSnapshot,
            String manifestSha256, String targetColumn, String modelSignatureSha256) {}

    public static PublicationReceipt requirePublished(MetaFileFixture authority, String tenant, String catalog,
            String schema, String table) throws Exception {
        return requireColumnPublished(authority, tenant, catalog, schema, table, "embedding", 1);
    }

    public static PublicationReceipt requireColumnPublished(MetaFileFixture authority, String tenant,
            String catalog, String schema, String table, String target) throws Exception {
        return requireColumnPublished(authority, tenant, catalog, schema, table, target, 1);
    }

    /** Each generated target must have its own actual publication while retaining the original commit identity. */
    public static PublicationReceipt requireColumnPublished(MetaFileFixture authority, String tenant,
            String catalog, String schema, String table, String target, int expectedRows) throws Exception {
        var deadline = Instant.now().plusSeconds(10);
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
        var reader = authority.generatedWorkReader();
        var jobs = authority.generationJobs();
        var scope = new GeneratedWorkReader.Scope(authority.generatedMaintenanceHolder(),
                authority.executionAuthorityEpoch(), tenant);
        var discovered = new ArrayList<Published>();
        Optional<ByteString> after = Optional.empty();
        do {
            var page = reader.discover(scope, after, deadline, workflow);
            for (var work : page.rows()) {
                var source = work.source();
                if (!work.tenant().equals(tenant) || !source.catalog().equals(catalog)
                        || !source.schema().equals(schema) || !source.table().equals(table)
                        || work.publication().isEmpty()
                        || work.publication().orElseThrow().state() != GeneratedWorkReader.State.PUBLISHED) {
                    continue;
                }
                Optional<GenerationClient.Work> job;
                try {
                    job = jobs.generatedTarget(work, target, deadline, workflow);
                } catch (IllegalStateException notThisTarget) {
                    continue;
                }
                if (job.isEmpty() || job.orElseThrow().publication().isEmpty()
                        || job.orElseThrow().cancelled().isPresent()
                        || job.orElseThrow().initial().size() != expectedRows) {
                    continue;
                }
                discovered.add(new Published(work, job.orElseThrow()));
            }
            after = page.next();
        } while (after.isPresent());
        assertThat(discovered).as("Original published generated target %s.%s.%s.%s", catalog, schema, table, target)
                .isNotEmpty();
        var selected = discovered.stream()
                .max(Comparator.comparingLong(value -> value.work().source().snapshot())).orElseThrow();
        var work = selected.work();
        var job = selected.job();
        var publication = job.publication().orElseThrow();
        var generated = work.publication().orElseThrow();
        assertThat(work.fingerprint()).matches("[0-9a-f]{64}");
        assertThat(generated.manifest().digest()).matches("[0-9a-f]{64}");
        assertThat(publication.manifest()).matches("[0-9a-f]{64}");
        assertThat(generated.manifest().query()).isEqualTo(work.query());
        assertThat(generated.manifest().proposal()).isEqualTo(work.proposal());
        String execution = new GenerationJobKey(tenant, job.original().job()).executionId();
        long totalBytes = 0;
        var workers = new HashSet<String>();
        for (int rank = 0; rank < job.initial().size(); rank++) {
            var completion = jobs.completion(job, rank, deadline, workflow).orElseThrow();
            var report = TaskReport.parseFrom(completion.report());
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(report.hasArtifactWork()).isTrue();
            assertThat(report.getAttempt().getQueryOrJobId()).isEqualTo(execution);
            var owner = report.getAttempt().getExecutionOwner();
            assertThat(owner.getOwnerId()).isNotBlank();
            assertThat(owner.getOwnerIncarnation()).isNotBlank();
            assertThat(owner.getFencingToken()).isPositive();
            var artifact = report.getArtifactWork();
            assertThat(artifact.getJobId()).isEqualTo(execution);
            assertThat(artifact.hasError()).isFalse();
            assertThat(artifact.getSourceId()).isEqualTo(sourceId(catalog, schema, table));
            assertThat(artifact.getSourceSnapshot()).isEqualTo(Long.toString(work.source().snapshot()));
            List<ArtifactObject> outputs = artifact.getOutputsList();
            assertThat(outputs).extracting(ArtifactObject::getObjectRole)
                    .containsExactlyInAnyOrder("GENERATED_VALUES", "ROW_LOCATORS");
            for (var output : outputs) {
                assertThat(output.getSourceObjectId()).isNotBlank();
                assertThat(output.getSizeBytes()).isPositive();
                assertThat(output.getRowCount()).isOne();
                assertThat(output.getChecksum().getDigest().size()).isEqualTo(32);
                totalBytes = Math.addExact(totalBytes, output.getSizeBytes());
            }
            String worker = report.getAttempt().getWorkerExecutionIdentity().getIncarnationId();
            assertThat(worker).isNotBlank();
            workers.add(worker);
        }
        return new PublicationReceipt(Long.toString(work.source().snapshot()), work.fingerprint(), totalBytes,
                publication.manifest(), Set.copyOf(workers));
    }

    private record Published(GeneratedWorkReader.Work work, GenerationClient.Work job) {}

    private static String sourceId(String catalog, String schema, String table) {
        return catalog + "." + schema + "." + table;
    }

    /** Count of Meta-published generated works observed through the original directory read. */
    public static long publishedWorkCount(MetaFileFixture authority, String tenant) throws Exception {
        var deadline = Instant.now().plusSeconds(10);
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
        var reader = authority.generatedWorkReader();
        var scope = new GeneratedWorkReader.Scope(authority.generatedMaintenanceHolder(),
                authority.executionAuthorityEpoch(), tenant);
        long count = 0;
        Optional<ByteString> after = Optional.empty();
        do {
            var page = reader.discover(scope, after, deadline, workflow);
            count = Math.addExact(count, page.rows().stream()
                    .filter(work -> work.publication().filter(publication ->
                            publication.state() == GeneratedWorkReader.State.PUBLISHED).isPresent())
                    .count());
            after = page.next();
        } while (after.isPresent());
        return count;
    }
}
