package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.PaimonInsertRoster;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowAttemptState;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.substrait.InsertLiteralRows;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.assertThat;

/** The actual two-worker SQL issuer may not enter either Worker until its entire original roster is durable. */
@E2ETest
@Tag("native-runtime-owner")
public class IndependentPaimonWriterCohortE2ETest {
    private static final String CREATE="CREATE TABLE lake.db.docs (id BIGINT) WITH ('file.format'='parquet','manifest.merge-min-count'='1000')";
    @Test void originalWriterCohortIsDurableBeforeFirstTransport(@TempDir Path scratch)throws Exception{qualify(scratch);}
    public static void qualify(Path scratch)throws Exception{
        var destinations=List.of(new AtomicReference<URI>(),new AtomicReference<URI>());
        try(var minio=IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
            var p=IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT);
            var first=new ProcessWorkerHttpRelay(destinations.get(0)::get);var second=new ProcessWorkerHttpRelay(destinations.get(1)::get)){
            var relays=List.of(first,second);var endpoint=IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            p.allowCatalog("lake","db");p.enableOrdinaryWriteReceipts();
            p.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake","warehouse",endpoint),CREATE);
            var dir=p.enableCoordinatorQualification(PaimonWriterRosterFixtureMain.class,PaimonWriterRosterFixtureMain.DIRECTORY,
                    "paimon-write-roster",ProcessMutationFaults.class);
            p.reports().mapWorkerHttpPorts(worker->{
                int i=switch(worker.workerId()){case "local-worker-1"->0;case "local-worker-2"->1;default->throw new IllegalStateException();};
                destinations.get(i).set(URI.create("http://"+worker.httpHost()+":"+worker.httpPort()));return relays.get(i).port();
            });
            p.startCoordinatorAndFirstWorker();p.verifyProvisionedPaimon();
            p.enrollPaimonCompaction("lake",IndependentPaimonCompactionE2ETest.unqualifiedCreate(p,scratch,"lake"));
            p.command(CREATE,ResultProtocol.GRPC_TLS);
            var key=new SourceTableKey(ProcessSecurityAuthority.TENANT,new SchemaTableName("db","docs"));
            var host=p.paimon("lake");var initial=host.initial(key).orElseThrow();
            var values=new StringJoiner(",");var expected=new ArrayList<Long>();
            for(int i=0;i<160;i++){long v=i%53;values.add("("+v+")");expected.add(v);}
            var external=new ConcurrentHashMap<String,TaskRequest>();
            for(var relay:relays)relay.beforeDelivery(transfer->{
                if(!transfer.isTaskSubmission())return;
                try{
                    var task=transfer.submittedTask().taskRequest();if(task.getTaskKind()!=TaskKind.TASK_KIND_WRITE)return;
                    var cut=TaskWindowObservation.parseFrom(Files.readAllBytes(dir.resolve("ready.pb")));
                    var attempt=task.getAttempt();var seal=CanonicalTaskAdmissionSeals.create(task);
                    assertThat(cut.getExecutionId()).isEqualTo(attempt.getQueryOrJobId());assertThat(cut.getExpectedSlots()).isEqualTo(2);
                    assertThat(cut.getSlotsReserved()).isEqualTo(2);assertThat(cut.getCreditsUsed()).isEqualTo(2);
                    assertThat(cut.getSlotsList()).allMatch(s->s.getState()==TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_RESERVED);
                    var slot=cut.getSlotsList().stream().filter(s->s.getSlotIndex()==attempt.getPartitionId()).findFirst().orElseThrow();
                    assertThat(slot.getTaskId()).isEqualTo(attempt.getTaskId());
                    assertThat(slot.getAttemptId()).isEqualTo(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(seal.getAttempt().toByteString()).getDigest().substring(0,16));
                    assertThat(external.putIfAbsent(attempt.getTaskId(),task)).isNull();
                }catch(Exception e){throw new IllegalStateException("Missing preceding applied Meta roster",e);}
            });
            var pool=Executors.newSingleThreadExecutor();
            try{
                Files.createFile(dir.resolve("armed"));
                var written=pool.submit(()->p.command("INSERT INTO lake.db.docs VALUES "+values,ResultProtocol.GRPC_TLS));
                org.awaitility.Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(90))
                        .until(()->written.isDone()||Files.isRegularFile(dir.resolve("before-second.pb")));
                if(written.isDone())throw new AssertionError("Actual SQL completed before its second reservation: "+written.get());
                var applied=TaskWindowMutationReceipt.parseFrom(Files.readAllBytes(dir.resolve("first.pb")));
                var held=TaskWindowMutationRequest.parseFrom(Files.readAllBytes(dir.resolve("before-second.pb")));
                assertThat(applied.getSlotsReserved()).isOne();assertThat(applied.getReserved().getSlotIndex()).isZero();
                assertThat(held.getReserve().getSlotIndex()).isOne();assertThat(held.getWindowId()).isEqualTo(PaimonInsertRoster.WINDOW);
                assertThat(external).isEmpty();Files.delete(dir.resolve("armed"));
                var completed=written.get(120,TimeUnit.SECONDS);
                assertThat(completed.queryId()).isEqualTo(held.getExecutionId());assertThat(external).hasSize(2);
                var actual=new ArrayList<Long>();
                for(var task:external.values().stream().sorted(Comparator.comparingInt(t->t.getAttempt().getPartitionId())).toList()){
                    actual.addAll(InsertLiteralRows.decode(task.getSubstraitPlan(),List.of("id")).stream().map(row->row.getLong("id")).toList());
                }
                assertThat(actual).containsExactlyElementsOf(expected); // repeats and accepted order, not only a set.
                var receipts=new HashMap<String,byte[]>();
                for(var delivery:p.reports().deliveries()){
                    var r=delivery.report();if(!completed.queryId().equals(r.queryId())||r.writeResult()==null)continue;
                    var metadata=r.writeResult().commitMetadata();if(metadata==null||!PaimonWorkerWriteReceipt.isEnvelope(metadata))continue;
                    var previous=receipts.putIfAbsent(r.taskId(),metadata);
                    if(previous!=null)assertThat(previous).containsExactly(metadata);
                    assertThat(r.terminalEvidence()).isNotNull();
                    assertThat(r.terminalEvidence().report().getAttempt()).isEqualTo(external.get(r.taskId()).getAttempt());
                }
                assertThat(receipts.keySet()).containsExactlyInAnyOrderElementsOf(external.keySet());
                var members=new ArrayList<PaimonInsertRoster.Issued>();
                var versions=new HashSet<String>();
                for(var task:external.values().stream().sorted(Comparator.comparingInt(t->t.getAttempt().getPartitionId())).toList()){
                    var receipt=PaimonWorkerWriteReceipt.decode(receipts.get(task.getAttempt().getTaskId()));
                    var seal=CanonicalTaskAdmissionSeals.create(task);
                    assertThat(receipt.seal()).isEqualTo(seal);assertThat(receipt.sdkFragment()).isNotEmpty();
                    var data=receipt.object();assertThat(data.revision().versionId()).isNotBlank();
                    assertThat(versions.add(data.uri()+"@"+data.revision().versionId())).isTrue();
                    members.add(PaimonInsertRoster.Issued.of(seal,receipt.allocationSha256(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(task.getExecutionOptions().getWrite().getOutputBinding().toByteArray())));
                }
                var roster=new PaimonInsertRoster(members);
                var ready=TaskWindowObservation.parseFrom(Files.readAllBytes(dir.resolve("ready.pb")));
                assertThat(ready.getPlanRosterSha256()).isEqualTo(roster.digest());
                assertThat(ready.getParticipantSetSha256()).isEqualTo(roster.participants());
                assertThat(applied.getReserved().getRosterEntrySha256()).isEqualTo(members.get(0).commitment(0));
                assertThat(held.getReserve().getRosterEntrySha256()).isEqualTo(members.get(1).commitment(1));
                var accepted=host.select(key,OptionalLong.empty()).orElseThrow().publication();
                assertThat(accepted.root()).isEqualTo(initial.root());assertThat(accepted.snapshot()).isOne();
                assertThat(host.rows(accepted).stream().map(row->row.getLong("id")).sorted().toList())
                        .containsExactlyElementsOf(expected.stream().sorted().toList());
                for(var relay:relays)assertThat(relay.forwardingFailures()).isEmpty();
            }finally{Files.deleteIfExists(dir.resolve("armed"));pool.shutdownNow();}
        }
    }
}
