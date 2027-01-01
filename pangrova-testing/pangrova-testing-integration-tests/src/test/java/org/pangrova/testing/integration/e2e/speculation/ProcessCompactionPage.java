package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.coordinator.query.statement.CompactionIssuance;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Reconstruct the exact page and every terminal dispatch from retained versioned evidence. */
record ProcessCompactionPage(CompactionPlanPage plan, List<Group> groups) {
    record Group(String worker, String task, CompactionStage.Receipt receipt, TaskReport report, TaskReport drain) {}

    private static String position(CompactionPlanPage.Cursor cursor) {
        return Sha256Digests.sha256Hex(cursor.plan().identity().admissionSha256() + "/"
                + cursor.ordinal() + "/" + cursor.token().orElse(""));
    }

    static ProcessCompactionPage read(DataInputStream in, IndependentStageStorage objects, String scope,
            UUID table, UUID run, long epoch, long ordinal) throws IOException {
        String plan = in.readUTF();
        String cursor = in.readUTF();
        String next = in.readUTF();
        var content = object(in, objects, scope);
        var page = CompactionPlanPageCodec.fromJson(new String(content, StandardCharsets.UTF_8));
        assertThat(CompactionPlanPageCodec.toJson(page).getBytes(StandardCharsets.UTF_8)).containsExactly(content);
        assertThat(position(page.cursor())).isEqualTo(cursor);
        assertThat(page.cursor().ordinal()).isEqualTo(ordinal);
        assertThat(page.next().map(ProcessCompactionPage::position).orElse("")).isEqualTo(next);
        var admission = page.cursor().plan();
        assertThat(admission.identity().admissionSha256()).isEqualTo(plan);
        assertThat(admission.run().runId()).isEqualTo(run);
        assertThat(admission.run().tableId()).isEqualTo(table);
        assertThat(admission.run().epoch()).isEqualTo(epoch);
        var digest = Sha256Digests.sha256();
        digest.update(Sha256Digests.sha256().digest(content));
        var groups = new ArrayList<Group>();
        assertThat(in.readInt()).isEqualTo(page.groups().size());
        for (var group : page.groups()) {
            var attempt = UUID.fromString(in.readUTF());
            assertThat(in.readUTF()).isEqualTo(group.inputInventorySha256());
            var worker = in.readUTF();
            var host = in.readUTF();
            int port = in.readInt();
            var checksum = in.readUTF();
            var owner = org.pangrova.protocol.meta.v1.TaskWindowOwnerFence.parseDelimitedFrom(in);
            var participant = in.readUTF();
            var attemptDigest = in.readUTF();
            long expiry = in.readLong();
            var issued = CompactionIssuance.read(object(in, objects, scope), worker, host, port);
            var task = issued.request();
            var seal = CanonicalTaskAdmissionSeals.create(task);
            assertThat(HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray()))
                    .isEqualTo(checksum);
            var original = seal.getAttempt();
            assertThat(original.getQueryOrJobId()).isEqualTo(run.toString()).isEqualTo(owner.getExecutionId());
            assertThat(original.getExecutionOwner().getOwnerId()).isEqualTo(owner.getOwnerId());
            assertThat(original.getExecutionOwner().getOwnerIncarnation()).isEqualTo(owner.getOwnerIncarnation());
            assertThat(original.getExecutionOwner().getFencingToken()).isEqualTo(owner.getFencingToken());
            assertThat(Sha256Digests.sha256Hex(original.getWorkerExecutionIdentity().toByteArray()))
                    .isEqualTo(participant);
            assertThat(Sha256Digests.sha256Hex(original.toByteArray()).substring(0, 32)).isEqualTo(attemptDigest);
            assertThat(seal.getDeadlineEpochMs()).isEqualTo(expiry);
            var work = CompactionStageCodec.decodeTask(task);
            assertThat(work.pageOrdinal()).isEqualTo(ordinal);
            assertThat(work.attempt()).isEqualTo(CompactionPlanPageCodec.reconstructAttempt(admission, group, attempt));
            var bytes = object(in, objects, scope);
            digest.update(Sha256Digests.sha256().digest(bytes));
            var report = TaskReport.parseFrom(bytes);
            assertThat(report.toByteArray()).containsExactly(bytes);
            var proof = CompactionStageCodec.requireStageReport(task, report);
            var drain = object(in, objects, scope);
            var terminal = CanonicalExecutionDrainReports.decode(drain, task.getAttempt());
            assertThat(terminal.toByteArray()).containsExactly(drain);
            assertThat(terminal.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(terminal.getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            groups.add(new Group(worker, issued.event().taskId(), proof, report, terminal));
        }
        assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(in.readUTF());
        return new ProcessCompactionPage(page, List.copyOf(groups));
    }

    private static byte[] object(DataInputStream in, IndependentStageStorage storage, String scope) throws IOException {
        assertThat(in.readUTF()).isEqualTo(scope);
        var key = in.readUTF();
        assertThat(key).startsWith("private/source-frame/");
        var version = in.readUTF();
        assertThat(version).isNotBlank().isNotEqualTo("null");
        var length = in.readLong();
        assertThat(length).isBetween(1L, 16L * 1024 * 1024);
        var hash = in.readUTF();
        var object = storage.objects().getObjectAsBytes(get -> get.bucket(storage.sourceBucket()).key(key)
                .versionId(version).range("bytes=0-" + (length - 1)));
        assertThat(object.response().versionId()).isEqualTo(version);
        assertThat(object.response().contentRange()).isEqualTo("bytes 0-" + (length - 1) + "/" + length);
        var body = object.asByteArray();
        assertThat(body).hasSize(Math.toIntExact(length));
        assertThat(Sha256Digests.sha256Hex(body)).isEqualTo(hash);
        return body;
    }
}
