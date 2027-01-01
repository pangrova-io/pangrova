package org.pangrova.testing.integration.catalog;

import jdk.jfr.consumer.RecordingFile;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Read-only evidence from the live, independently installed Workers. No replacement issuer or data source. */
public final class PaimonIndependentCompactionWorker implements AutoCloseable {
    private static final String EVENT = "org.pangrova.PaimonStageMembership";
    private final Path directory;
    private final String name = "paimon_" + UUID.randomUUID().toString().replace("-", "");
    private final Map<String, Long> pids;
    private final Set<Long> active = new HashSet<>();

    private PaimonIndependentCompactionWorker(Path directory, Map<String, Long> pids) {
        this.directory = directory;
        this.pids = Map.copyOf(pids);
    }

    public static PaimonIndependentCompactionWorker observe(Path parent, Map<String, Long> pids) throws Exception {
        assertThat(pids.keySet()).containsExactlyInAnyOrder("local-worker-1", "local-worker-2");
        assertThat(pids.values()).doesNotHaveDuplicates().doesNotContain(ProcessHandle.current().pid());
        var capture = new PaimonIndependentCompactionWorker(Files.createTempDirectory(parent,"issued-stages-"),pids);
        var profile = Files.writeString(capture.directory.resolve("membership.jfc"),
                "<?xml version=\"1.0\"?><configuration version=\"2.0\" label=\"Paimon original memberships\" provider=\"Pangrova\" description=\"No paths or credentials\">"
                + "<event name=\"" + EVENT + "\"><setting name=\"enabled\">true</setting><setting name=\"stackTrace\">false</setting></event></configuration>");
        try {
            for (var pid : pids.values()) {
                assertThat(ProcessHandle.of(pid).orElseThrow().isAlive()).isTrue();
                capture.command(pid, "JFR.start", "name=" + capture.name, "settings=" + profile);
                capture.active.add(pid);
            }
            return capture;
        } catch (Exception | Error error) {
            try { capture.close(); } catch (Exception cleanup) { error.addSuppressed(cleanup); }
            throw error;
        }
    }

    public record Physical(String worker, TaskRequest issued, TaskReport reported, TaskReport drained,
            UUID attempt, long preflight, long submitted, long firstStatus, long drainRequested) {}

    /** Compare original Meta receipts with both wire replies and observations in the elected process, not another Worker. */
    public void require(UUID run, java.util.List<Physical> groups) throws Exception {
        assertThat(groups).isNotEmpty();
        var observed = new HashMap<String, Map<UUID, Set<String>>>();
        for (var worker : pids.entrySet()) {
            var file = directory.resolve(worker.getKey() + ".jfr");
            command(worker.getValue(), "JFR.dump", "name=" + name, "filename=" + file);
            var attempts = new HashMap<UUID, Set<String>>();
            try(var recording = new RecordingFile(file)) {
                while(recording.hasMoreEvents()) {
                    var event = recording.readEvent();
                    if (!EVENT.equals(event.getEventType().getName())) continue;
                    var attempt = UUID.fromString(event.getString("attempt"));
                    attempts.computeIfAbsent(attempt, ignored -> new HashSet<>()).add(event.getString("operation"));
                }
            }
            observed.put(worker.getKey(), attempts);
        }
        var ids = new HashSet<UUID>();
        for (var group : groups) {
            var task = group.issued();var ref = CompactionStageLocator.of(task);
            assertThat(ref.run()).isEqualTo(run);assertThat(ref.attempt()).isEqualTo(group.attempt());
            assertThat(ids.add(ref.attempt())).isTrue();
            assertThat(group.preflight()).isLessThan(group.submitted());
            // A positive preflight cannot start the real task or emit its first Worker status.
            assertThat(group.firstStatus()).isGreaterThanOrEqualTo(group.submitted());
            assertThat(group.drainRequested()).isGreaterThanOrEqualTo(group.submitted());
            var receipt = CompactionStageCodec.requireStageReport(task, group.reported());
            assertThat(receipt.identity().attemptId()).isEqualTo(group.attempt());
            assertThat(group.drained().getAttempt()).isEqualTo(CanonicalTaskAdmissionSeals.create(task).getAttempt());
            assertThat(group.drained().getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(group.drained().getExecutionDrainState()).isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            assertThat(observed.get(group.worker()).get(ref.attempt())).containsExactlyInAnyOrder("MEMBERS","MEMBER");
            for (var other : observed.entrySet()) {
                if (!group.worker().equals(other.getKey())) assertThat(other.getValue()).doesNotContainKey(ref.attempt());
            }
        }
    }

    private void command(long pid,String... action) throws IOException, InterruptedException {
        var args = new java.util.ArrayList<String>();
        args.add(Path.of(System.getProperty("java.home"),"bin","jcmd").toString());args.add(Long.toString(pid));
        java.util.Collections.addAll(args,action);
        var log=Files.createTempFile(directory,"observe-",".log");
        var process=new ProcessBuilder(args).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        if (!process.waitFor(20,TimeUnit.SECONDS)) {
            process.destroyForcibly(); throw new IOException("Worker recording command timed out");
        }
        var result=Files.readString(log);
        if (process.exitValue()!=0 || result.contains("Could not") || result.contains("Exception") || result.contains("not found")) {
            throw new IOException("Actual Worker recording unavailable: " + result);
        }
    }

    @Override public void close() throws Exception {
        Exception failure = null;
        for (var pid : Set.copyOf(active)) {
            try { command(pid, "JFR.stop", "name="+name);active.remove(pid); }
            catch(Exception e) { if (failure==null) failure=e; else failure.addSuppressed(e); }
        }
        if (failure!=null) throw failure;
    }
}
