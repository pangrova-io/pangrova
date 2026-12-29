package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.file.api.exception.FileStorageException;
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

    MetaStageImportIntents(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime);
    }

    @Override
    public Job submit(Submission submission, UserIdentity identity) {
        requireActor(identity, submission.tenantId(), submission.principal());
        var original = MetaStageImportSubmission.encode(submission);
        var outcome = MetaFileRegistryCall.invoke(runtime, "submit Stage import",
                (client, actor, deadline, workflow) ->
                        client.stageImports().submit(actor, original, deadline, workflow));
        if (outcome instanceof Refused<Long> refused) {
            if (refused.reason() == Reason.CONFLICT) {
                // Only an already committed, byte-identical request satisfies a concurrent submission.
                return current(submission.importId(), submission.tenantId(), submission.principal())
                        .filter(row -> row.stored().original().equals(original)).map(Request::job)
                        .orElseThrow(MetaStageImportIntents::denied);
            }
            throw refusal(refused.reason());
        }
        return request(submission, false);
    }

    @Override
    public Optional<Job> find(UUID id, String tenant, String principal) {
        return current(id, tenant, principal).map(Request::job);
    }

    @Override
    public Job cancel(UUID id, String tenant, UserIdentity identity) {
        requireActor(identity, tenant, identity.principal());
        var row = current(id, tenant, identity.principal()).orElseThrow(MetaStageImportIntents::denied);
        if (row.stored().cancelRequested()) return row.job();
        var outcome = MetaFileRegistryCall.invoke(runtime, "cancel Stage import",
                (client, actor, deadline, workflow) -> client.stageImports().cancel(
                        actor, row.stored(), deadline, workflow));
        if (outcome instanceof Refused<Long> refused) throw refusal(refused.reason());
        return request(row.job().submission(), true);
    }

    private record Request(Stored stored, Job job) {}

    private Optional<Request> current(UUID id, String tenant, String principal) {
        var selected = MetaFileRegistryCall.invoke(runtime, "read Stage import",
                (client, actor, deadline, workflow) -> client.stageImports().find(
                        id, tenant, principal, deadline, workflow));
        if (selected instanceof Missing<Stored>) return Optional.empty();
        if (selected instanceof Rejected<Stored> rejected) throw refusal(rejected.reason());
        Stored row = ((Found<Stored>) selected).value();
        var original = MetaStageImportSubmission.decode(row.original());
        if (!original.importId().equals(id) || !original.tenantId().equals(tenant)
                || !original.principal().equals(principal)) throw denied();
        return Optional.of(new Request(row, request(original, row.cancelRequested())));
    }

    private static Job request(Submission original, boolean cancelled) {
        return new Job(original, List.of(), Optional.empty(), cancelled, false, Optional.empty());
    }

    private static void requireActor(UserIdentity actor, String tenant, String principal) {
        if (!actor.groups().isEmpty() || !tenant.equals(actor.attributes().get("tenant_id"))
                || !actor.principal().equals(principal)) throw denied();
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Stage import requires the original authorized subject and request");
    }

    private static RuntimeException refusal(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) return denied();
        return new FileStorageException("Stage import refused by Meta: " + reason);
    }
}
