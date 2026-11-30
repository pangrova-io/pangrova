package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.file.importing.StageImportChildWriter;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.coordinator.file.importing.StageImportWriteAdmission;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceAuthority;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportCurrentAuthority;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource;

import javax.sql.DataSource;
import java.util.Objects;

/** Optional first-cohort Stage composition; only explicit trusted backend identity enables the surface. */
final class StageImportRuntime implements AutoCloseable {
    private static final String BACKEND_PROPERTY = "pangrova.stage-import.managed-backend-sha256";
    private static final int POLL_BATCH = 8;
    private final Dependencies deps;
    private final JdbcStageImportJobStore jobs;
    private final JdbcStageImportStore imports;
    private final StageImportCurrentAuthority authority;
    private final FileSpaceAccessService fileAccess;
    private final WorkerFileClient fileClient;
    private StageImportJobService service;

    record Dependencies(DataSource source, CatalogRegistry catalogs, AccessControl accessControl,
                        CoordinatorBootstrapConfig config, WorkerManager workers, AuditEventEmitter audit,
                        TenantResolver tenants, HighAvailabilityCoordinationService coordination) {}

    /** Requires explicit operator-selected physical managed backend; absent configuration advertises nothing. */
    static StageImportRuntime create(Dependencies deps) {
        String backend = System.getProperty(BACKEND_PROPERTY, "");
        if (backend.isBlank()) return null;
        if (!Sha256Digests.isSha256Hex(backend)) throw new IllegalArgumentException("Invalid managed Stage backend");
        return new StageImportRuntime(deps, backend);
    }

    private StageImportRuntime(Dependencies deps, String backend) {
        this.deps = deps;
        var source = Objects.requireNonNull(deps.source(), "Stage import requires PostgreSQL authority");
        var access = Objects.requireNonNull(deps.accessControl(), "Stage import requires authorization");
        var catalogs = Objects.requireNonNull(deps.catalogs(), "Stage import requires a catalog registry");
        Objects.requireNonNull(deps.tenants(), "Stage import requires active tenant resolution");
        Objects.requireNonNull(deps.coordination(), "Stage import requires durable execution ownership");
        String secret = deps.config().internalAuthSecret();
        if (secret == null || secret.isBlank()) throw new IllegalArgumentException("Stage import requires file grants");
        var spaces = new JdbcFileSpaceRegistry(source);
        var profiles = new JdbcStorageProfileRegistry(source);
        var subjects = new JdbcFileSpaceAuthority(source, new JdbcTenantStore(source));
        var tables = catalogs.tableControl();
        authority = new StageImportCurrentAuthority(new StageImportCurrentAuthority.Dependencies(
                spaces, profiles, subjects, access, access, tables::findById, access), source, catalogs, backend);
        var fence = new JdbcExecutionTransactionFence();
        jobs = new JdbcStageImportJobStore(source, fence);
        imports = new JdbcStageImportStore(source, fence, authority);
        var context = FileSpaceAccessService.FileSpaceAccessContext.of(
                System.getProperty("pangrova.files.managed-storage-profile", ""),
                () -> deps.workers().getActiveWorkers().stream()
                        .map(worker -> "http://" + worker.host() + ":" + worker.httpPort()).toList(),
                new FileGrantAudit(Objects.requireNonNull(deps.audit())::emit), secret, subjects);
        fileAccess = new FileSpaceAccessService(spaces, profiles, access, context);
        fileClient = WorkerFileClient.create(secret);
    }

    StageImportWriteAdmission writeAdmission() {
        return new StageImportWriteAdmission(jobs, imports, authority);
    }

    void start(QueryManager queries, QueryStateJournal journal, WriteCommitJournal writes,
               RemoteTaskDispatcher dispatcher) {
        var prep = new org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher(
                imports, journal, deps.source(), deps.workers(), dispatcher, deps.coordination()::getCurrentEpoch);
        var child = new StageImportChildWriter(queries, journal, writes, new OtelExecutionTraceContextFactory());
        service = new StageImportJobService(new StageImportJobService.Dependencies(jobs, imports,
                StageImportJobService.ownership(deps.coordination(), deps.config().coordinatorId()),
                authority, (submission, path, actor) -> fileClient.head(fileAccess.stageImportHead(actor,
                        new FileSpaceAccessService.StageHeadScope(submission.stageId(), submission.stageRevision(),
                                submission.profileName(), submission.profileIncarnation().toString(),
                                submission.profileRevision()), path)), prep, child), POLL_BATCH);
    }

    StageImportsResource publicResource() {
        return new StageImportsResource(Objects.requireNonNull(service), deps.tenants());
    }

    StageImportSourceResource privateResource() {
        return new StageImportSourceResource(imports, authority, deps.coordination());
    }

    void poll() { if (service != null) service.pollOnce(); }
    void recover(ExecutionAnchor anchor) { if (service != null) service.recoverClaim(anchor); }

    @Override
    public void close() { if (service != null) service.close(); }
}
