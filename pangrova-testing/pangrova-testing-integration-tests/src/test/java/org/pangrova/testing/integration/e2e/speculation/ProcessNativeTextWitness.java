package org.pangrova.testing.integration.e2e.speculation;

import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.protocol.catalog.NativeTextTaskEvidence;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Records the actual independent Coordinator→Worker submission and matches the joined Native
 * report by its full attempt. An INFO log, readiness endpoint or unbound result cannot pass. */
final class ProcessNativeTextWitness implements AutoCloseable {
    private final ProcessWorkerHttpRelay relay;
    private final IndependentLocalProcesses processes;
    ProcessNativeTextWitness(IndependentLocalProcesses processes)throws Exception {
        this.processes=processes;var target=new AtomicReference<URI>();relay=new ProcessWorkerHttpRelay(()->Objects.requireNonNull(target.get()));
        processes.reports().mapWorkerHttpPorts(actual->{target.set(URI.create("http://"+actual.httpHost()+":"+actual.httpPort()));return relay.port();});
    }
    void require(long start,java.sql.Statement sql,boolean hybrid)throws Exception{
        var originalQuery = new OriginalIndexQueryEvidence(start, sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                .lastAcceptedSubmission().orElseThrow());
        var queries=new java.util.HashSet<String>();int count=0;
        for(var t:relay.transfers()){
            if(t.receivedNanos()<start||!t.isTaskSubmission())continue;
            var s=t.submittedTask();var task=s.taskRequest();
            if(!originalQuery.includes(t.receivedNanos(), task.getAttempt()) || !NativeTextTaskEvidence.candidate(task))continue;
            assertThat(s.taskApproval().startsWith(SubmitTaskRequest.NATIVE_TEXT_PREFIX)).isTrue();
            assertThat(NativeTextTaskEvidence.require(task,s.taskApproval())).isEqualTo(CanonicalTaskAdmissionSeals.create(task));
            assertThat(task.getOperatorBindingsCount()).isEqualTo(hybrid?2:1);queries.add(task.getAttempt().getQueryOrJobId());count++;
            var nativeReport=await("matching Native text reader terminal").atMost(Duration.ofSeconds(10)).until(()->processes.reports().deliveries().stream()
                .map(d->d.report().canonicalStatus()).filter(Objects::nonNull).filter(r->r.getAttempt().equals(task.getAttempt())
                    &&r.getExecutionDrainState()==ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).findFirst().orElse(null),Objects::nonNull);
            assertThat(nativeReport.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
            assertThat(nativeReport.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);assertThat(nativeReport.hasNativeTaskStats()).isTrue();
        }
        assertThat(count).as("issued original Native text tasks").isPositive();assertThat(queries).containsExactly(originalQuery.submission().queryId());assertThat(relay.forwardingFailures()).isEmpty();
    }
    public void close()throws InterruptedException{relay.close();}
}
