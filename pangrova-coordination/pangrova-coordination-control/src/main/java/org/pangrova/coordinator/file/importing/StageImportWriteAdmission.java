package org.pangrova.coordinator.file.importing;

import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.common.enums.StagePublicationMode;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.StageImportWritePermit;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.Collectors;

import static org.pangrova.persistence.file.api.importing.StageFrozenNativeInputs.nativeInputs;

/** Re-derives the exact admitted kernel SQL and FILE rows from the sealed manifest and original parent authority. */
public final class StageImportWriteAdmission {
    private final StageImportJobStore jobs;
    private final StageImportPublication imports;
    private final StageImportJobService.Authority authority;
    private final Optional<FrozenAdmission> frozen;

    public record FrozenAdmission(ManagedFileCapabilityKeyring keys,
            Function<FrozenStageNativeInput.Prepared, StageImportStore.FrozenNativeClaim> writer) {
        public FrozenAdmission {
            Objects.requireNonNull(keys);
            Objects.requireNonNull(writer);
        }
    }

    public StageImportWriteAdmission(StageImportJobStore jobs, StageImportPublication imports,
                                     StageImportJobService.Authority authority) {
        this(jobs, imports, authority, Optional.empty());
    }

    /** Installs an independently qualified private placement resolver without changing governed admission. */
    public StageImportWriteAdmission(StageImportJobStore jobs, StageImportPublication imports,
            StageImportJobService.Authority authority, Optional<FrozenAdmission> frozen) {
        this.frozen = Objects.requireNonNull(frozen);
        this.jobs = Objects.requireNonNull(jobs);
        this.imports = Objects.requireNonNull(imports);
        this.authority = Objects.requireNonNull(authority);
    }

    /** Normal FILE MANAGED writes never call this port. Exact kernel permits remain subject to current authority. */
    public void require(QuerySession session, String originalSql, InsertStatement statement,
                        ConnectorTableMetadata metadata) {
        var current = admitted(session);
        if (!current.rows().sql().equals(originalSql)
                || !statement.columns().equals(Optional.of(List.of(current.permit().fileColumn())))
                || statement.values().size() != current.rows().expectedRows()) throw denied();
        requireManagedColumn(metadata, current.permit().fileColumn(),
                current.rows().rows().stream().map(StageImportRows.FileRow::mimeType));
    }

    /** Recheck the same actor, sealed rows and parent fence before borrowing or renewing a writer. */
    public StageImportWritePermit requireCurrent(QuerySession session) {
        return admitted(session).permit();
    }

    /** Reconstruct the exact original request for an authenticated child receipt. */
    public QueryAcceptanceRequest originalRequest(QuerySession session) {
        return original(admitted(session));
    }

    private static QueryAcceptanceRequest original(Admitted current) {
        var rows = current.rows();
        return StageImportChildWriter.original(current.manifest(), rows.childExecutionId(),
                rows.sqlSha256(), rows.rowManifestSha256());
    }

    /** Reject another SQL string or idempotency key before the query journal accepts a child. */
    public void requireOriginal(QuerySession session, String sql, QueryAcceptanceRequest request) {
        var current = admitted(session);
        if (!current.rows().sql().equals(sql) || !original(current).equals(request)) throw denied();
    }

    private record Admitted(StageImportManifest manifest, StageImportWritePermit permit, StageImportRows.Plan rows) {}

    private Admitted admitted(QuerySession session) {
        var permit = session.stageImportWrite().orElseThrow(StageImportWriteAdmission::denied);
        var job = jobs.owned(permit.importId(), permit.parentAnchor());
        var submission = job.submission();
        requireJob(job, session);
        var actor = authority.current(submission);
        if (actor == null || !submission.principal().equals(actor.principal()) || !actor.groups().isEmpty()) {
            throw denied();
        }
        var manifest = job.manifest().orElseThrow();
        if (!permit.manifestSha256().equals(manifest.sha256()) || session.sqlSessionAdmission().isPresent()
                || session.internalMaterializationExecution()) throw denied();
        if (submission.publicationMode() == StagePublicationMode.EXACT_VERSIONED) {
            var installed = frozen.orElseThrow(StageImportWriteAdmission::denied);
            var prepared = FrozenStageNativeInput.requireStarted(nativeInputs(imports), manifest, actor,
                    permit.parentAnchor(),
                    installed.keys());
            var claim = nativeInputs(imports).observeFrozenNativeClaim(manifest.importId(), manifest.sha256(), actor,
                    permit.parentAnchor()).orElseThrow(StageImportWriteAdmission::denied);
            if (!claim.equals(installed.writer().apply(prepared))
                    || !nativeInputs(imports).requireAuthorizedFrozenWrite(manifest.importId(), manifest.sha256(), actor,
                            permit.parentAnchor()).write().equals(prepared.binding())) throw denied();
            return requirePlan(manifest, permit, prepared.nativePermit(claim), prepared.binding(),
                    prepared.rows(), session);
        }
        if (submission.publicationMode() != StagePublicationMode.GOVERNED_CONTENT) throw denied();
        var state = imports.read(manifest.importId(), manifest.sha256(), actor, permit.parentAnchor());
        var binding = state.writeBinding().orElseThrow(StageImportWriteAdmission::denied);
        if (state.aborted() || state.published().isPresent()) throw denied();
        var plan = StageImportRows.plan(manifest, state.verified(), state.joinedSources(),
                submission.destination().target());
        var expected = permit(binding, manifest.importId(), manifest.sha256(), permit.parentAnchor());
        return requirePlan(manifest, permit, expected, binding, plan, session);
    }

    private static void requireJob(StageImportJobStore.Job job, QuerySession session) {
        var submission = job.submission();
        if (job.cancelRequested() || job.terminal().isPresent() || !job.childSubmissionStarted()
                || !submission.tenantId().equals(session.tenantId()) || session.userIdentity() == null
                || !submission.principal().equals(session.userIdentity().principal())
                || !session.userIdentity().groups().isEmpty() || job.manifest().isEmpty()) throw denied();
    }

    private static Admitted requirePlan(StageImportManifest manifest, StageImportWritePermit permit,
            StageImportWritePermit expected, StageImportStore.StageWriteIntent binding, StageImportRows.Plan plan,
            QuerySession session) {
        if (!permit.equals(expected) || !plan.childExecutionId().equals(session.queryId())
                || !plan.sqlSha256().equals(binding.sqlSha256())
                || !plan.rowManifestSha256().equals(binding.rowManifestSha256())
                || plan.expectedRows() != binding.expectedRows()) throw denied();
        return new Admitted(manifest, permit, plan);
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
                                             Stream<String> mimeTypes) {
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
        if (!whitelist.isEmpty()
                && mimeTypes.anyMatch(mimeType -> !whitelist.contains(mimeType.toLowerCase(Locale.ROOT)))) {
            throw denied();
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact current Stage child write authority is not established");
    }
}
