package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.StageImportAuthorityClient.Page;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Destination;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.IntakePage;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.IntakeReceipt;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.UUID;
import java.util.function.Consumer;

import static org.pangrova.persistence.file.api.importing.StageImportJobStore.MAX_PAGE_SOURCES;
import static org.pangrova.server.coordinator.bootstrap.MetaStageImportIntents.refusal;

/** A draft is invisible to discovery. Only a complete, authorized, canonical selection can be activated. */
record MetaStageIntake(CoordinatorMetaRuntime runtime, MetaStageImportIntents requests) {
    /** Intake freezes the first admitted base. Only a later head of that very same table can be observed. */
    static void requireOriginal(Submission first, Submission page) {
        var initial = first.destination();
        var observed = page.destination();
        var expected = new Destination(initial.tableId(), initial.target(), initial.physicalTableId(),
                initial.catalogIncarnation(), initial.catalogRevision(), observed.baseVersion());
        if (observed.baseVersion() < initial.baseVersion() || !observed.equals(expected)
                || first.selection().mode() != page.selection().mode()
                || !first.withSelection(page.selection()).equals(new Submission(page.importId(), page.tenantId(),
                        page.principal(), page.stageId(), page.stageRevision(), page.profileName(),
                        page.profileIncarnation(), page.profileRevision(), initial, page.backendSha256(),
                        page.publicationMode(), page.selection()))) throw changed();
    }

    IntakeReceipt append(Submission page, IntakePage intake, Runnable reauthorize) {
        var id = page.importId();
        var prior = requests.current(id, page.tenantId(), page.principal());
        int start = Math.multiplyExact(intake.ordinal(), MAX_PAGE_SOURCES);
        int end = start + intake.selection().sources().size();
        int expected = pages(intake.sourceCount());
        long revision = 0;
        var digest = ByteString.copyFrom(HexFormat.of().parseHex(intake.selectionSha256()));
        var all = new ArrayList<StageSourceSelection.Source>();
        var first = page;
        if (!page.selection().equals(intake.selection())) throw changed();
        reauthorize.run();
        if (prior.isPresent()) {
            var row = prior.orElseThrow();
            first = row.job().submission();
            var draft = row.stored().publication().intake();
            requireOriginal(first, page);
            all.addAll(first.selection().sources());
            if (draft == null) {
                if (intake.sourceCount() != all.size()
                        || !intake.selectionSha256().equals(first.selection().intakeSha256())) throw changed();
            } else {
                requireLive(row);
                if (draft.getSourceCount() != intake.sourceCount()
                        || !draft.getSelectionSha256().equals(digest)) throw changed();
            }
            if (end <= all.size()) {
                if (!all.subList(start, end).equals(page.selection().sources())) throw changed();
                return new IntakeReceipt(id, pages(all.size()), expected, draft == null);
            }
            revision = row.stored().revision();
        }
        if (start != all.size()) throw changed();
        all.addAll(page.selection().sources());
        var selected = new StageSourceSelection(page.selection().mode(), all);
        if (!selected.sources().equals(all)) throw changed();
        var original = MetaStageImportSubmission.encode(first.withSelection(selected));
        long current = revision;
        var result = MetaFileRegistryCall.invoke(runtime, "append Stage intake page",
                (client, actor, deadline, workflow) -> client.stageImports().intake(
                        actor, original, current, intake.sourceCount(), digest, deadline, workflow));
        if (result instanceof Refused<Long> refused) throw refusal(refused.reason());
        return new IntakeReceipt(id, pages(end), expected, false);
    }

    Job activate(UUID id, String tenant, String principal, Consumer<Submission> reauthorize) {
        var row = requests.current(id, tenant, principal).orElseThrow(MetaStageIntake::changed);
        var original = row.job().submission();
        reauthorize.accept(original);
        var draft = row.stored().publication().intake();
        if (draft == null) return row.job();
        requireLive(row);
        if (draft.getSourceCount() != original.relativePaths().size()
                || !original.selection().intakeSha256().equals(MetaStageChildCommits.hex(draft.getSelectionSha256()))) {
            throw changed();
        }
        var result = MetaFileRegistryCall.invoke(runtime, "activate Stage intake",
                (client, actor, deadline, workflow) -> client.stageImports().activate(
                        actor, row.stored(), deadline, workflow));
        if (result instanceof Refused<Long> refused) throw refusal(refused.reason());
        return requests.find(id, tenant, principal).filter(job -> job.submission().equals(original))
                .orElseThrow(MetaStageIntake::changed);
    }

    int expire(int limit) {
        var result = MetaFileRegistryCall.invoke(runtime, "read expired Stage drafts",
                (client, actor, deadline, workflow) -> client.stageImports().expired(limit, deadline, workflow));
        if (result instanceof Rejected<Page> refusal) throw refusal(refusal.reason());
        var ids = ((Found<Page>) result).value().ids();
        for (var id : ids) {
            var change = MetaFileRegistryCall.invoke(runtime, "expire Stage draft",
                    (client, actor, deadline, workflow) -> client.stageImports().expire(actor, id, deadline, workflow));
            if (change instanceof Refused<Long> refused) throw refusal(refused.reason());
        }
        return ids.size();
    }

    private static void requireLive(MetaStageImportIntents.Request row) {
        var publication = row.stored().publication();
        if (!publication.observed().isBefore(MetaWireCodec.decodeInstant(publication.intake().getExpiresAt()))) {
            throw changed();
        }
    }

    private static int pages(int count) {
        return (count + MAX_PAGE_SOURCES - 1) / MAX_PAGE_SOURCES;
    }

    private static AccessDeniedException changed() {
        return new AccessDeniedException("Stage intake differs from its original authorized selection");
    }
}
