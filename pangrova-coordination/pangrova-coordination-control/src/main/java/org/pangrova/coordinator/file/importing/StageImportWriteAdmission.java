package org.pangrova.coordinator.file.importing;

import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.common.enums.StagePublicationMode;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.StageImportWritePermit;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;

/** Re-derives the exact admitted kernel SQL and FILE rows from durable V160/V165 evidence. */
public final class StageImportWriteAdmission {
    private final StageImportJobStore jobs;
    private final StageImportStore imports;
    private final StageImportJobService.Authority authority;

    public StageImportWriteAdmission(StageImportJobStore jobs, StageImportStore imports,
                                     StageImportJobService.Authority authority) {
        this.jobs = Objects.requireNonNull(jobs);
        this.imports = Objects.requireNonNull(imports);
        this.authority = Objects.requireNonNull(authority);
    }

    /** Normal FILE MANAGED writes never call this port. Exact kernel permits remain subject to current authority. */
    public void require(QuerySession session, String originalSql, InsertStatement statement,
                        ConnectorTableMetadata metadata) {
        var permit = session.stageImportWrite().orElseThrow(StageImportWriteAdmission::denied);
        var job = jobs.owned(permit.importId(), permit.parentAnchor());
        var submission = job.submission();
        if (submission.publicationMode() != StagePublicationMode.GOVERNED_CONTENT) throw denied();
        requireJob(job, session);
        var actor = authority.current(submission);
        if (actor == null || !submission.principal().equals(actor.principal()) || !actor.groups().isEmpty()) {
            throw denied();
        }
        var manifest = job.manifest().orElseThrow();
        if (!permit.manifestSha256().equals(manifest.sha256())) throw denied();
        var state = imports.read(manifest.importId(), manifest.sha256(), actor, permit.parentAnchor());
        var binding = state.writeBinding().orElseThrow(StageImportWriteAdmission::denied);
        if (state.aborted() || state.published().isPresent()) throw denied();
        var plan = StageImportRows.plan(manifest, state.verified(), state.joinedSources(),
                submission.destination().target());
        requirePlan(permit, binding, manifest, plan, session, originalSql, statement);
        requireManagedColumn(metadata, binding.fileColumn(), state);
    }

    private static void requireJob(StageImportJobStore.Job job, QuerySession session) {
        var submission = job.submission();
        if (job.cancelRequested() || job.terminal().isPresent() || !job.childSubmissionStarted()
                || !submission.tenantId().equals(session.tenantId()) || session.userIdentity() == null
                || !submission.principal().equals(session.userIdentity().principal())
                || !session.userIdentity().groups().isEmpty() || job.manifest().isEmpty()) throw denied();
    }

    private static void requirePlan(StageImportWritePermit permit, StageImportStore.StageWriteIntent binding,
            org.pangrova.file.api.importing.StageImportManifest manifest, StageImportRows.Plan plan,
            QuerySession session, String originalSql, InsertStatement statement) {
        if (!permit.equals(permit(binding, manifest.importId(), manifest.sha256(), permit.parentAnchor()))
                || !plan.childExecutionId().equals(session.queryId()) || !plan.sql().equals(originalSql)
                || !plan.sqlSha256().equals(binding.sqlSha256())
                || !plan.rowManifestSha256().equals(binding.rowManifestSha256())
                || !statement.columns().equals(java.util.Optional.of(List.of(binding.fileColumn())))
                || statement.values().size() != binding.expectedRows()) throw denied();
    }

    static StageImportWritePermit permit(StageImportStore.StageWriteIntent binding, java.util.UUID importId,
                                         String manifestSha256,
                                         org.pangrova.execution.api.ownership.ExecutionAnchor parent) {
        return new StageImportWritePermit(importId, binding.childExecutionId(), manifestSha256,
                binding.rowManifestSha256(), binding.sqlSha256(), parent, binding.destinationTableId(),
                binding.catalogName(), binding.schemaName(), binding.tableName(), binding.fileColumn(),
                binding.physicalTableId(), binding.catalogIncarnation(), binding.catalogRevision(),
                binding.baseVersion());
    }

    private static void requireManagedColumn(ConnectorTableMetadata metadata, String column,
                                             StageImportStore.State state) {
        var properties = metadata.properties();
        try {
            if (!metadata.columns().contains(column) || !metadata.fileColumns().contains(
                    new FileColumnDeclaration(column, FileColumnStorageMode.MANAGED))) {
                throw denied();
            }
        } catch (IllegalArgumentException malformedDeclaration) {
            throw denied();
        }
        String allowed = properties.get("pangrova.file.allowed_types");
        if (allowed == null || allowed.isBlank()) return;
        var whitelist = Arrays.stream(allowed.split(",")).map(String::trim)
                .map(value -> value.toLowerCase(Locale.ROOT)).filter(value -> !value.isBlank())
                .collect(Collectors.toUnmodifiableSet());
        if (!whitelist.isEmpty() && state.verified().stream().anyMatch(copy ->
                !whitelist.contains(copy.receipt().mimeType().toLowerCase(Locale.ROOT)))) {
            throw denied();
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact current Stage child write authority is not established");
    }
}
