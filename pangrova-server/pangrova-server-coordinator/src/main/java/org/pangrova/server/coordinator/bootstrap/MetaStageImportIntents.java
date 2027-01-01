package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.metastore.client.MetadataConfirmedWriteRequest;
import org.pangrova.metastore.client.StageImportAuthorityClient.Discovery;
import org.pangrova.metastore.client.StageImportAuthorityClient.Head;
import org.pangrova.metastore.client.StageImportAuthorityClient.Owner;
import org.pangrova.metastore.client.StageImportAuthorityClient.Page;
import org.pangrova.metastore.client.StageImportAuthorityClient.Step;
import org.pangrova.metastore.client.StageImportAuthorityClient.TicketStep;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.StageImportAuthorityClient.Stored;
import org.pangrova.persistence.file.api.importing.StageImportIntents;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Request state only. The checkpoint owner must join physical progress before reporting a runnable job. */
final class MetaStageImportIntents implements StageImportIntents {
    private final CoordinatorMetaRuntime runtime;
    private final java.util.concurrent.atomic.LongAdder ownedRosterReads = new java.util.concurrent.atomic.LongAdder();

    MetaStageImportIntents(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime);
    }

    @Override
    public Job submit(Submission submission, UserIdentity identity) {
        requireActor(identity, submission.tenantId(), submission.principal());
        var original = MetaStageImportSubmission.encode(submission);
        var outcome = MetaFileRegistryCall.invoke(runtime, "submit Stage import",
                (client, actor, deadline, workflow) ->
                        client.stageImports().submit(MetadataConfirmedWriteRequest.stageSubmission(
                                Submission.WRITE_SCHEMA, actor, original, deadline), workflow));
        if (outcome instanceof Refused<Long> refused) {
            if (refused.reason() == Reason.CONFLICT) {
                // Only an already committed, byte-identical request satisfies a concurrent submission.
                return current(submission.importId(), submission.tenantId(), submission.principal())
                        .filter(row -> row.stored().publication().intake() == null
                                && row.stored().original().equals(original)).map(Request::job)
                        .orElseThrow(MetaStageImportIntents::denied);
            }
            throw refusal(refused.reason());
        }
        return request(submission, false);
    }

    @Override
    public Optional<Job> find(UUID id, String tenant, String principal) {
        return current(id, tenant, principal).filter(row -> row.stored().publication().intake() == null)
                .map(Request::job);
    }

    @Override
    public Job cancel(UUID id, String tenant, UserIdentity identity) {
        requireActor(identity, tenant, identity.principal());
        var row = current(id, tenant, identity.principal()).orElseThrow(MetaStageImportIntents::denied);
        if (row.stored().publication().intake() != null) throw denied();
        if (row.stored().cancelRequested() || row.job().terminal().isPresent()) return row.job();
        var outcome = MetaFileRegistryCall.invoke(runtime, "cancel Stage import",
                (client, actor, deadline, workflow) -> client.stageImports().cancel(
                        actor, row.stored(), deadline, workflow));
        if (outcome instanceof Refused<Long> refused) throw refusal(refused.reason());
        return MetaStageImportProgress.job(row.job().submission(), row.stored(), true);
    }

    record Request(Stored stored, Job job) {}

    private static Owner owner(UUID id, ExecutionAnchor anchor) {
        if (!anchor.executionId().equals("stage-import:" + id)) throw denied();
        return new Owner(anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
    }

    record Cursor(Discovery position, Submission submission) {}

    Cursor discovery(UUID id, ExecutionAnchor anchor) {
        var owner = owner(id, anchor);
        var selected = MetaFileRegistryCall.invoke(runtime, "read Stage discovery cursor",
                (client, actor, deadline, workflow) -> client.stageImports().discovery(
                        id, actor, owner, deadline, workflow));
        if (selected instanceof Rejected<Discovery> rejected) throw refusal(rejected.reason());
        if (!(selected instanceof Found<Discovery> found)) throw denied();
        var cursor = found.value();
        var original = MetaStageImportSubmission.decode(cursor.original());
        if (!original.importId().equals(id) || cursor.ordinal() > original.relativePaths().size()) throw denied();
        return new Cursor(cursor, original);
    }

    void checkpoint(Cursor cursor, ExecutionAnchor anchor, Step step, Head head) {
        var owner = owner(cursor.submission().importId(), anchor);
        var changed = MetaFileRegistryCall.invoke(runtime, "checkpoint Stage discovery",
                (client, actor, deadline, workflow) -> client.stageImports().checkpoint(
                        actor, owner, cursor.position(), step, head, deadline, workflow));
        if (changed instanceof Refused<Long> refused) throw refusal(refused.reason());
    }

    private final java.util.concurrent.atomic.LongAdder exactReads = new java.util.concurrent.atomic.LongAdder();

    long exactReads() { return exactReads.sum(); }

    long ownedRosterReads() { return ownedRosterReads.sum(); }

    Request owned(UUID id, ExecutionAnchor anchor) {
        var owner = owner(id, anchor);
        var selected = MetaFileRegistryCall.invoke(runtime, "read owned Stage import",
                (client, actor, deadline, workflow) -> client.stageImports().owned(
                        id, actor, owner, deadline, workflow));
        if (selected instanceof Rejected<Stored> rejected) throw refusal(rejected.reason());
        if (!(selected instanceof Found<Stored> found)) throw denied();
        var row = found.value();
        ownedRosterReads.increment();
        var original = MetaStageImportSubmission.decode(row.original());
        if (!original.importId().equals(id)) throw denied();
        return new Request(row, MetaStageImportProgress.job(original, row, row.cancelRequested()));
    }

    void advance(Request row, ExecutionAnchor anchor, Step step, Head head) {
        var owner = owner(row.job().submission().importId(), anchor);
        var changed = MetaFileRegistryCall.invoke(runtime, "advance Stage import",
                (client, actor, deadline, workflow) -> client.stageImports().advance(
                        actor, owner, row.stored(), step, head, deadline, workflow));
        if (changed instanceof Refused<Long> refused) throw refusal(refused.reason());
    }

    MetaStageIntake intake() {
        return new MetaStageIntake(runtime, this);
    }

    void publication(Request row, ExecutionAnchor anchor,
            org.pangrova.metastore.client.StageImportAuthorityClient.Phase phase, ByteString evidence) {
        var owner = owner(row.job().submission().importId(), anchor);
        var changed = MetaFileRegistryCall.invoke(runtime, "advance Stage publication",
                (client, actor, deadline, workflow) -> client.stageImports().publication(
                        actor, owner, row.stored(), phase, evidence, deadline, workflow));
        if (changed instanceof Refused<Long> refused) throw refusal(refused.reason());
    }

    void ticket(Request row, ExecutionAnchor anchor, TicketStep step, ByteString preparation, ByteString evidence) {
        var owner = owner(row.job().submission().importId(), anchor);
        var changed = MetaFileRegistryCall.invoke(runtime, "advance Stage preparation",
                (client, actor, deadline, workflow) -> client.stageImports().ticket(
                        actor, owner, row.stored(), step, preparation, evidence, deadline, workflow));
        if (changed instanceof Refused<Long> refused) throw refusal(refused.reason());
    }

    java.util.Optional<Integer> candidate(Request row, ExecutionAnchor anchor, UUID publication) {
        var id = row.job().submission().importId();
        var owner = owner(id, anchor);
        var result = MetaFileRegistryCall.invoke(runtime, "find Stage candidate",
                (client, actor, deadline, workflow) -> client.stageImports().candidate(
                        id, actor, owner, row.stored(), publication, deadline, workflow));
        if (result instanceof Rejected<?> rejected) throw refusal(rejected.reason());
        if (!(result instanceof Found<java.util.Optional<Integer>> found)) throw denied();
        return found.value();
    }

    ByteString exact(Request row, ExecutionAnchor anchor, int ordinal, Integer after) {
        var id = row.job().submission().importId();
        var owner = owner(id, anchor);
        var result = MetaFileRegistryCall.invoke(runtime, "read exact Stage publication",
                (client, actor, deadline, workflow) -> client.stageImports().exact(
                        id, actor, owner, row.stored(), ordinal, after, deadline, workflow));
        if (result instanceof Rejected<ByteString> rejected) throw refusal(rejected.reason());
        if (!(result instanceof Found<ByteString> found)) throw denied();
        exactReads.increment();
        return found.value();
    }

    ByteString preparation(Request row, ExecutionAnchor anchor, String taskId, ByteString redeemed) {
        var id = row.job().submission().importId();
        var owner = owner(id, anchor);
        var result = MetaFileRegistryCall.invoke(runtime, "read original Stage preparation",
                (client, actor, deadline, workflow) -> client.stageImports().preparation(
                        id, actor, owner, row.stored(), taskId, redeemed, deadline, workflow));
        if (result instanceof Rejected<ByteString> rejected) throw refusal(rejected.reason());
        if (!(result instanceof Found<ByteString> found)) throw denied();
        return found.value();
    }

    org.pangrova.metastore.client.StageImportAuthorityClient.Preparation joined(
            Request row, ExecutionAnchor anchor, String taskId) {
        var id = row.job().submission().importId();
        var owner = owner(id, anchor);
        var result = MetaFileRegistryCall.invoke(runtime, "confirm original Stage join",
                (client, actor, deadline, workflow) -> client.stageImports().joined(
                        id, actor, owner, row.stored(), taskId, deadline, workflow));
        if (result instanceof Rejected<?> rejected) throw refusal(rejected.reason());
        if (!(result instanceof Found<org.pangrova.metastore.client.StageImportAuthorityClient.Preparation> found)) {
            throw denied();
        }
        return found.value();
    }

    Page pending(boolean exact, boolean includeFrozenWrites, long after, int limit) {
        var selected = MetaFileRegistryCall.invoke(runtime, "select Stage imports",
                (client, actor, deadline, workflow) -> client.stageImports().runnable(
                        exact, includeFrozenWrites, after, limit, deadline, workflow));
        if (selected instanceof Rejected<Page> rejected) throw refusal(rejected.reason());
        if (!(selected instanceof Found<Page> found)) throw denied();
        return found.value();
    }

    Optional<Request> current(UUID id, String tenant, String principal) {
        var selected = MetaFileRegistryCall.invoke(runtime, "read Stage import",
                (client, actor, deadline, workflow) -> client.stageImports().find(
                        id, tenant, principal, deadline, workflow));
        if (selected instanceof Missing<Stored>) return Optional.empty();
        if (selected instanceof Rejected<Stored> rejected) throw refusal(rejected.reason());
        Stored row = ((Found<Stored>) selected).value();
        var original = MetaStageImportSubmission.decode(row.original());
        if (!original.importId().equals(id) || !original.tenantId().equals(tenant)
                || !original.principal().equals(principal)) throw denied();
        return Optional.of(new Request(row, MetaStageImportProgress.job(original, row, row.cancelRequested())));
    }

    private static Job request(Submission original, boolean cancelled) {
        return new Job(original, List.of(), Optional.empty(), cancelled, false, Optional.empty());
    }

    static void requireActor(UserIdentity actor, String tenant, String principal) {
        if (!actor.groups().isEmpty() || !tenant.equals(actor.attributes().get("tenant_id"))
                || !actor.principal().equals(principal)) throw denied();
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Stage import requires the original authorized subject and request");
    }

    static RuntimeException refusal(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) return denied();
        return new FileStorageException("Stage import refused by Meta: " + reason);
    }
}
