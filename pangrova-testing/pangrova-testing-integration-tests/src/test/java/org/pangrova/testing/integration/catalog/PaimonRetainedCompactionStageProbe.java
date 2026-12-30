package org.pangrova.testing.integration.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Cross-process observations; this probe never constructs a stage report, metadata proposal or publication. */
public final class PaimonRetainedCompactionStageProbe {
    private PaimonRetainedCompactionStageProbe() {}

    record Endpoint(String workerId,String host,int port,WorkerExecutionIdentity identity) {}

    /** Every SDK prepared object must be the same version actually consumed by issue; no Worker starts before the entire prefix seals. */
    public static void requireOriginalPrefix(Path gate,PaimonPreparedRecoveryProcess.Cut cut,List<CompactionPlanPage> pages) throws Exception {
        assertThat(pages).isNotEmpty();
        long seal=0,previousSettlement=0;
        for(int i=0;i<pages.size();i++){
            var page=pages.get(i);
            assertThat(page.cursor().plan().run().runId()).isEqualTo(cut.run());
            assertThat(page.cursor().plan().run().tableId()).isEqualTo(cut.table());
            assertThat(page.cursor().plan().run().epoch()).isEqualTo(cut.originalEpoch());
            if(i==0)assertThat(page.cursor().ordinal()).isZero();
            else assertThat(pages.get(i-1).next()).contains(page.cursor());
            if(i+1==pages.size())assertThat(page.next()).isEmpty();
            var prepared=confirmed(gate,cut,page.cursor().ordinal(),10);
            var issued=confirmed(gate,cut,page.cursor().ordinal(),1);
            assertThat(issued.subList(4,issued.size())).containsExactlyElementsOf(prepared.subList(4,prepared.size()));
            var raw=CompactionPlanPageCodec.toJson(page).getBytes(StandardCharsets.UTF_8);
            assertThat(prepared).hasSize(14);
            assertThat(prepared.get(4)).isEqualTo(page.cursor().plan().identity().admissionSha256());
            assertThat(prepared.get(7)).isEqualTo(String.join(",",page.groups().stream().map(g->g.inputInventorySha256()).toList()));
            assertThat(prepared.get(9)).matches("[a-f0-9]{64}");
            assertThat(prepared.get(10)).endsWith("/page/"+Sha256Digests.sha256Hex(raw)+".pb");
            assertThat(prepared.get(11)).isNotBlank().isNotEqualTo("null");
            assertThat(Long.parseLong(prepared.get(12))).isEqualTo(raw.length);
            assertThat(prepared.get(13)).isEqualTo(Sha256Digests.sha256Hex(raw));
            long advance=Long.parseLong(prepared.get(2));
            assertThat(advance).isGreaterThan(seal);seal=advance;
        }
        for(var page:pages){
            var issue=confirmed(gate,cut,page.cursor().ordinal(),1);var settled=confirmed(gate,cut,page.cursor().ordinal(),3);
            assertThat(settled).hasSize(4);
            assertThat(Long.parseLong(issue.get(2))).isGreaterThan(Math.max(seal,previousSettlement));
            previousSettlement=Long.parseLong(settled.get(2));
            assertThat(previousSettlement).isGreaterThan(Long.parseLong(issue.get(2)));
        }
    }

    private static List<String> confirmed(Path gate,PaimonPreparedRecoveryProcess.Cut cut,long ordinal,int action) throws Exception {
        var path=gate.resolve("confirmed-"+cut.run()+"-"+ordinal+"-"+action);
        org.awaitility.Awaitility.await("exact confirmed Paimon action "+action+" ordinal "+ordinal)
                .atMost(Duration.ofSeconds(20)).until(()->Files.isRegularFile(path));
        var lines=Files.readAllLines(path);
        assertThat(lines.get(0)).isEqualTo(cut.table().toString());
        assertThat(Long.parseLong(lines.get(1))).isEqualTo(cut.originalEpoch());
        assertThat(Long.parseLong(lines.get(2))).isPositive();
        assertThat(lines.get(3)).matches("[a-f0-9]{64}");
        return lines;
    }

    public static void requireKnownReplies(Path gate,UUID run,int groups,int stageObjects)throws Exception{
        for(String phase:List.of("object","stage","start","retain","publish")){
            var prefix=phase+"_"+run;
            int count="object".equals(phase)?stageObjects:"stage".equals(phase)?groups:1;
            assertThat(count).isPositive();
            try(var paths=Files.list(gate)){
                assertThat(paths.filter(p->p.getFileName().toString().startsWith("applied-"+prefix)).count()).isEqualTo(count);
            }
            try(var paths=Files.list(gate)){
                var resolved=paths.filter(p->p.getFileName().toString().startsWith("lookup-"+prefix)).toList();
                assertThat(resolved).hasSize(1);
                var label=resolved.get(0).getFileName().toString().substring(7);
                var reply=Files.readAllLines(resolved.get(0));
                assertThat(reply).hasSize(3);assertThat(reply.get(0)).matches("[0-9a-f]+");assertThat(Long.parseLong(reply.get(1))).isPositive();
                assertThat(reply.get(2)).matches("[0-9a-f]{64}");assertThat(reply).containsExactlyElementsOf(Files.readAllLines(gate.resolve("applied-"+label)));
            }
        }
    }

    /** This assertion requires the source's original failed terminal and a different actual lease in each successor JVM. */
    public static void requireUnsubmitted(PaimonPreparedRecoveryProcess.Cut predecessor,List<PaimonPreparedRecoveryProcess.Cut> claims,
            TableMaintenanceRun terminal,Path gate) throws Exception {
        assertThat(claims).hasSizeBetween(1,2);
        assertThat(predecessor.successorEpoch()).isZero();
        assertThat(terminal.runId()).isEqualTo(predecessor.run());assertThat(terminal.tableId()).isEqualTo(predecessor.table());
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(terminal.finishedAt()).isNotNull();assertThat(terminal.versionAfter()).isEmpty();
        assertThat(terminal.details()).containsEntry("compaction_recovery","RETIRED_BEFORE_METADATA_SUBMISSION")
                .containsEntry("paimon_compaction_fingerprint",predecessor.originalFingerprint())
                .doesNotContainKeys("paimon_reference","paimon_snapshot_id");
        var previous=predecessor;
        for(var claim:claims){
            assertThat(claim.run()).isEqualTo(predecessor.run());assertThat(claim.table()).isEqualTo(predecessor.table());
            assertThat(claim.originalFingerprint()).isEqualTo(predecessor.originalFingerprint());
            assertThat(claim.originalEpoch()).isEqualTo(predecessor.originalEpoch());assertThat(claim.snapshot()).isEqualTo(predecessor.snapshot());
            assertThat(claim.executionFence()).isGreaterThan(previous.executionFence());
            assertThat(claim.pid()).isPositive().isNotEqualTo(previous.pid());
            assertThat(claim.incarnation()).isNotEqualTo(previous.incarnation());
            assertThat(claim.successorEpoch()).isGreaterThan(Math.max(predecessor.originalEpoch(),previous.successorEpoch()));
            assertThat(claim.successorAttempt()).isNotEqualTo(previous.successorAttempt());
            assertThat(claim.preparedProof()).matches("[a-f0-9]{64}").isNotEqualTo(previous.preparedProof());
            requireReceipt(gate,claim,"lease-released-"+claim.executionFence());
            previous=claim;
        }
        if(claims.size()==2)assertThat(Files.exists(gate.resolve("retired-"+claims.get(0).executionFence()))).isFalse();
        requireReceipt(gate,previous,"retired-"+previous.executionFence());
    }

    private static void requireReceipt(Path gate,PaimonPreparedRecoveryProcess.Cut successor,String label) throws Exception {
        var marker=gate.resolve(label);
        org.awaitility.Awaitility.await("independent successor "+label+" Meta receipt").atMost(Duration.ofSeconds(60))
                .until(()->Files.isRegularFile(marker));
        var proof=Files.readAllLines(marker);
        assertThat(proof).hasSize(8);
        assertThat(proof.subList(0,6)).containsExactly(successor.run().toString(),successor.table().toString(),
                successor.incarnation(),Long.toString(successor.executionFence()),Long.toString(successor.successorEpoch()),
                successor.successorAttempt().toString());
        assertThat(Long.parseLong(proof.get(6))).isPositive();assertThat(proof.get(7)).matches("[a-f0-9]{64}");
    }

    @FunctionalInterface
    public interface Restart { long reconnectWithSameWorkers() throws Exception; }

    /** The old process has reached the exact positive seal. Kill it there and verify both real terminal receipts. */
    public static void handoff(Path gate, PaimonPreparedRecoveryProcess.Cut original, Restart restart) throws Exception {
        assertThat(original.successorEpoch()).isZero();
        assertThat(original).isEqualTo(PaimonPreparedRecoveryProcess.Cut.read(gate.resolve("held")));
        long successorPid = restart.reconnectWithSameWorkers();
        assertThat(successorPid).isPositive().isNotEqualTo(original.pid()).isNotEqualTo(ProcessHandle.current().pid());
        org.awaitility.Awaitility.await("replacement Coordinator publishes the original positive seal")
                .atMost(java.time.Duration.ofSeconds(180))
                .until(() -> java.nio.file.Files.isRegularFile(gate.resolve("published")));
        var successor = PaimonPreparedRecoveryProcess.Cut.read(gate.resolve("published"));
        assertThat(successor.pid()).isEqualTo(successorPid);
        assertThat(successor.incarnation()).isNotEqualTo(original.incarnation());
        assertThat(successor.executionFence()).isGreaterThan(original.executionFence());
        assertThat(successor.successorEpoch()).isGreaterThan(original.originalEpoch());
        assertThat(successor.table()).isEqualTo(original.table());
        assertThat(successor.run()).isEqualTo(original.run());
        assertThat(successor.originalEpoch()).isEqualTo(original.originalEpoch());
        assertThat(successor.originalFingerprint()).isEqualTo(original.originalFingerprint());
        assertThat(successor.snapshot()).isEqualTo(original.snapshot());
        assertThat(successor.preparedProof()).isEqualTo(original.preparedProof());
        for (var label : List.of("retired", "lease-released")) {
            var marker = gate.resolve(label);
            org.awaitility.Awaitility.await("independent successor " + label + " Meta receipt")
                    .atMost(java.time.Duration.ofSeconds(60)).until(() -> java.nio.file.Files.isRegularFile(marker));
            var proof = java.nio.file.Files.readAllLines(marker);
            assertThat(proof).hasSize(8);
            assertThat(proof.subList(0, 6)).containsExactly(successor.run().toString(),
                    successor.table().toString(), successor.incarnation(), Long.toString(successor.executionFence()),
                    Long.toString(successor.successorEpoch()), successor.successorAttempt().toString());
            assertThat(Long.parseLong(proof.get(6))).isPositive();
            assertThat(proof.get(7)).matches("[a-f0-9]{64}");
        }
    }

    /** A real skipped Meta decision is not a publication. Original gRPC submit was executed once and then only resolved. */
    public static void requireNoRewrite(Path directory, UUID table, UUID run, long snapshot, long pid,
            List<CompactionPlanPage> pages, int submittedTasks) throws Exception {
        var sent = java.nio.file.Files.readAllLines(directory.resolve("skip-sent"));
        var confirmed = java.nio.file.Files.readAllLines(directory.resolve("skip-resolved"));
        assertThat(sent).hasSize(7);
        assertThat(sent.subList(0, 4)).containsExactly(table.toString(), run.toString(), Long.toString(snapshot), Long.toString(pid));
        assertThat(sent.get(4)).matches("[0-9a-f]+");
        assertThat(sent.get(5)).matches("[0-9a-f]{64}");
        assertThat(Long.parseLong(sent.get(6))).isPositive();
        assertThat(confirmed).containsExactlyElementsOf(sent);
        assertThat(submittedTasks).isZero();
        assertThat(pages).hasSize(1);
        var empty = pages.get(0);
        assertThat(empty.cursor().ordinal()).isZero();
        assertThat(empty.cursor().plan().run().tableId()).isEqualTo(table);
        assertThat(empty.cursor().plan().run().runId()).isEqualTo(run);
        assertThat(empty.groups()).isEmpty();
        assertThat(empty.next()).isEmpty();
    }

}
