package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.task.OriginalSourceTaskSelection;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalTaskRegistration;
import org.pangrova.metastore.client.SourcePublicationIntentCodec;
import org.pangrova.metastore.client.SourceTaskIntentCodec;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.protocol.v2.TaskRequest;

/** One original statement. Only a registration acknowledged by Meta and the same released Native winner can vote. */
final class MetaBlobSourceElection {
    record Allocated(SourcePublicationIntentCodec.Write write, String allocationSha256,
            String cohortSha256, String fragmentsSha256, String authorizationSha256, long rows, Instant deadline,
            List<OriginalSourceTaskSelection.Released> winners, MetaSourceObjects frames) {
        Allocated { winners = List.copyOf(winners); }
    }
    private record Registered(TaskRequest task, String worker, org.pangrova.metastore.client.TransferObject request,
            Instant deadline) {}
    private SourceTaskIntentCodec.Plan plan;
    private record Elected(SourcePublicationIntentCodec.Write write,String cohort,String fragments,String authorization,
            long rows,Instant deadline,List<OriginalSourceTaskSelection.Released> winners) {}
    private Elected election;
    private boolean voteStarted;
    private boolean allocationStarted;
    private boolean rejected;
    private MetaSourceObjects frames;
    private final Map<Partition, Registered> registrations = new HashMap<>();
    private final Map<Partition, OriginalSourceTaskSelection.Released> releases = new HashMap<>();

    synchronized SourceTaskIntentCodec.Plan originalPlan(SourceTaskIntentCodec.Owner owner, TaskRequest request,
            OriginalTaskRegistration registration) {
        var attempt = request.getAttempt();
        var original = request.getExecutionOptions().getWrite().getOutputBinding().getLance().getOriginalInputAllocation();
        var key = Partition.from(attempt);
        var exact = registration.writeBindingFrame();
        var next = new SourceTaskIntentCodec.Plan(owner, Sha256Digests.sha256Hex(original.toByteArray()),
                new ObjectRef(exact.revision(), exact.contentSha256()), registration.partitions());
        var anchor = owner.coordinator().anchor();
        if (!registration.executionId().equals(attempt.getQueryOrJobId()) || !registration.taskId().equals(attempt.getTaskId())
                || !registration.executionId().equals(anchor.executionId()) || !next.partitions().contains(key)
                || !request.getSecurity().getPrincipal().equals(owner.principal()) || !request.getSecurity().getTenantId().equals(owner.source().tenant())
                || !anchor.ownerId().equals(attempt.getExecutionOwner().getOwnerId())
                || !anchor.ownerIncarnation().equals(attempt.getExecutionOwner().getOwnerIncarnation())
                || anchor.fencingToken() != attempt.getExecutionOwner().getFencingToken()
                || !exact.contentSha256().equals(Sha256Digests.sha256Hex(registration.originalWriteBinding()))
                || !registration.requestFrame().contentSha256().equals(Sha256Digests.sha256Hex(registration.taskRequest()))
                || owner.baseVersion()!=request.getExecutionOptions().getWrite().getOutputBinding().getLance().getExpectedReadVersion()
                || owner.baseHeadRevision()!=Math.addExact(owner.baseVersion(),1) || plan != null && !plan.equals(next)) {
            throw new SecurityException("Registration differs from the original elected source plan");
        }
        return next;
    }
    synchronized void register(SourceTaskIntentCodec.Owner owner, TaskRequest request, OriginalTaskRegistration registration, MetaSourceObjects objects) {
        var next = originalPlan(owner,request,registration);
        var key = Partition.from(request.getAttempt());
        if (frames != null && !frames.equals(objects)) throw new SecurityException("Original frame provider changed");
        var issued = new Registered(request, registration.workerId(), registration.requestFrame(), registration.absoluteDeadline());
        var old = registrations.putIfAbsent(key, issued);
        if (old != null && !old.equals(issued)) throw new SecurityException("Original partition already issued differently");
        plan = next;
        frames = objects;
    }

    synchronized void requireRegistered(TaskRequest task, String worker) {
        var selected = registrations.get(Partition.from(task.getAttempt()));
        if (plan == null || registrations.size() != plan.partitions().size()
                || !registrations.keySet().containsAll(plan.partitions())
                || selected == null || !selected.worker().equals(worker) || !selected.task().equals(task)
                || !selected.deadline().isAfter(Instant.now()) || voteStarted) {
            throw new SecurityException("Incomplete or replaced Meta Blob task registration");
        }
    }

    synchronized void release(OriginalSourceTaskSelection.Released release) {
        var key = Partition.from(release.request().getAttempt());
        var registered = registrations.get(key);
        if (registered == null || !registered.task().equals(release.request()) || !registered.worker().equals(release.worker())) {
            throw new SecurityException("Source release does not belong to its original issued Worker");
        }
        var previous = releases.putIfAbsent(key, release);
        if (previous != null && !previous.same(release)) throw new SecurityException("Original Worker terminal changed");
    }

    void elect(CoordinatorMetaRuntime runtime, QualifiedTableName target, SourceTableState empty,
            WriteCommitEntry entry, Runnable requireCurrent) {
        SourceTaskIntentCodec.Plan frozen;
        List<OriginalSourceTaskSelection.Released> winners;
        Instant deadline;
        synchronized (this) {
            if (plan == null || registrations.size() != plan.partitions().size() || !registrations.keySet().equals(releases.keySet())) {
                throw new SecurityException("Original source election is not complete");
            }
            frozen = plan;
            winners = List.copyOf(releases.values());
            deadline = registrations.values().stream().map(Registered::deadline).min(Instant::compareTo).orElseThrow();
        }
        requireCurrent.run();
        var elected = empty.version()==0 ? OriginalSourceTaskSelection.electGenesis(empty, entry, target, frozen.partitions(), winners)
                : OriginalSourceTaskSelection.electAppend(empty,entry,target,frozen.partitions(),winners);
        var owner = frozen.owner().coordinator();
        var anchor = owner.anchor();
        var actor = runtime.sourceActor(deadline);
        if (!anchor.executionId().equals(entry.queryId()) || !actor.coordinatorId().equals(anchor.ownerId())
                || !actor.coordinatorIncarnation().equals(anchor.ownerIncarnation()) || actor.enrollmentRevision() != owner.enrollmentRevision()
                || !MessageDigest.isEqual(actor.certificateSha256(), HexFormat.of().parseHex(owner.coordinatorCertificate()))) {
            throw new SecurityException("Source election Coordinator changed");
        }
        var write = SourcePublicationIntentCodec.electedGenesis(frozen.owner(), elected.fingerprint(),
                elected.authorizationSha256(), elected.fragmentsSha256(), elected.cohortSha256(), elected.rows());
        var client = runtime.sourcePublicationAuthority();
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(30));
        var operation = ByteString.copyFrom(HexFormat.of().parseHex(Sha256Digests.sha256Hex(
                "pangrova-elected-blob-genesis-v17\0" + frozen.commitment() + elected.fingerprint())));
        var elect = client.originalTask(frozen, owner.coordinatorCertificate(),
                new SourceTaskIntentCodec.Elect(elected.fingerprint()), operation, deadline);
        synchronized (this) {
            if (voteStarted) {
                // A confirmed election may be read again. Never repeat an uncertain mutation.
                requireElection(target, empty, entry);
                return;
            }
            voteStarted = true;
        }
        if (!(client.mutateOrResolve(elect, workflow) instanceof SourcePublicationAuthorityClient.Known voted)
                || voted.receipt().getTaskProgress().getAction() != 4) throw new IllegalStateException("Original election not confirmed");
        requireCurrent.run();
        var actual = new Elected(write,elected.cohortSha256(),elected.fragmentsSha256(),elected.authorizationSha256(),
                elected.rows(),deadline,winners);
        synchronized(this){
            if(election!=null && !election.equals(actual))throw new SecurityException("Original source election changed");
            election=actual;
        }
    }
    /** Rejoin the immutable vote and original released task frames. No provider allocation is needed. */
    private synchronized Elected requireElection(QualifiedTableName target, SourceTableState source, WriteCommitEntry entry) {
        var actual = election;
        if (actual == null || rejected || allocationStarted || !actual.deadline().isAfter(Instant.now())
                || !actual.write().source().datasetUri().equals(source.datasetUri())
                || !actual.write().source().tableId().equals(source.tableId())
                || actual.write().source().generation() != source.generation()
                || !actual.write().source().tenant().equals(entry.tenantId())
                || !actual.write().owner().anchor().executionId().equals(entry.queryId())
                || actual.write().baseVersion() != source.version() || !actual.write().source().table().equals(target.table())
                || !actual.write().source().schema().equals(target.schema())
                || !actual.write().source().catalog().equals(target.catalog())) {
            throw new SecurityException("No exact original election for this publication");
        }
        var vote = source.version() == 0
                ? OriginalSourceTaskSelection.electGenesis(source, entry, target, plan.partitions(), actual.winners())
                : OriginalSourceTaskSelection.electAppend(source, entry, target, plan.partitions(), actual.winners());
        if (!actual.write().fingerprint().equals(vote.fingerprint()) || !actual.cohort().equals(vote.cohortSha256())
                || !actual.fragments().equals(vote.fragmentsSha256()) || actual.rows() != vote.rows()
                || !actual.authorization().equals(vote.authorizationSha256())) {
            throw new SecurityException("Changed original Blob election");
        }
        return actual;
    }

    long qualityRows(QualifiedTableName target, SourceTableState source, WriteCommitEntry entry) {
        return requireElection(target, source, entry).rows();
    }

    synchronized List<TaskRequest> reject(QualifiedTableName target, SourceTableState source, WriteCommitEntry entry) {
        var actual = requireElection(target, source, entry);
        rejected = true;
        return actual.winners().stream().map(OriginalSourceTaskSelection.Released::request).toList();
    }

    Allocated allocate(CoordinatorMetaRuntime runtime, QualifiedTableName target, SourceTableState source,
            WriteCommitEntry entry,Runnable requireCurrent) {
        final Elected actual;
        synchronized (this) {
            actual = requireElection(target, source, entry);
            allocationStarted = true;
        }
        requireCurrent.run();
        var write=actual.write();var deadline=actual.deadline();
        var client=runtime.sourcePublicationAuthority();var workflow=MetaCallDeadline.start(deadline,Duration.ofSeconds(30));
        var allocate = client.originalPreparation(write, new SourcePublicationIntentCodec.Allocate(), deadline);
        if (!(client.mutateOrResolve(allocate, workflow) instanceof SourcePublicationAuthorityClient.Known result)
                || !result.receipt().hasAllocated()) throw new IllegalStateException("Original allocation not confirmed");
        requireCurrent.run();
        return new Allocated(write, HexFormat.of().formatHex(result.receipt().getAllocated().getAllocationSha256().toByteArray()),
                actual.cohort(),actual.fragments(),actual.authorization(),actual.rows(),deadline,actual.winners(),frames);
    }
}
