package org.pangrova.coordinator.materialization;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.concurrent.ConcurrentHashMap;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.BaseEvidence;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.materialization.usecase.ReaderPinLeases;
import org.pangrova.connector.api.session.ConnectorSession;

/**
 * Binds publication reads to the actual query's issuance and durable reader leases.
 *
 * <p>Construction does not require a query: schema discovery and ordinary table planning may
 * happen before admission. Exposing a published generation does require both the lease service
 * and an open, engine-issued query authority. Session properties cannot provide that authority.
 * The operation permit prevents terminal cleanup from releasing pins while acquisition is still
 * in flight. The query lifecycle must use the same leases instance for renewal and release.
 * This adapter borrows both authorities and owns neither service.</p>
 */
public final class MaterializationReadPin implements Consumer<PublishedMaterialization> {

    private final Optional<ReaderPinLeases> leases;
    private final ConnectorSession session;
    private final Optional<NativeMaterializationCommits> commits;
    private final CatalogRegistry catalogs;
    private final ConcurrentHashMap<QualifiedTableName, BaseEvidence> outputs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<QualifiedTableName, CoordinatorGenerationOutputRetention.ReadSelection>
            retainedOutputs = new ConcurrentHashMap<>();

    public MaterializationReadPin(Optional<ReaderPinLeases> leases, ConnectorSession session) {
        this(leases, session, Optional.empty(), null);
    }

    /** Original admitted output is resolved under the same durable generation reader. */
    public MaterializationReadPin(Optional<ReaderPinLeases> leases, ConnectorSession session,
            Optional<NativeMaterializationCommits> commits, CatalogRegistry catalogs) {
        this.leases = Objects.requireNonNull(leases, "leases");
        this.session = Objects.requireNonNull(session, "session");
        this.commits = Objects.requireNonNull(commits, "commits");
        this.catalogs = commits.isPresent() ? Objects.requireNonNull(catalogs, "catalogs") : catalogs;
    }

    @Override
    public void accept(PublishedMaterialization published) {
        Objects.requireNonNull(published, "published");
        ReaderPinLeases service = leases.orElseThrow(() -> new IllegalStateException(
                "Published materialization reads require a reader pin lease service"));
        var authority = session.getQueryAuthority().orElseThrow(() -> new IllegalStateException(
                "Published materialization reads require an admitted query authority"));
        try (var operation = authority.enterOperation()) {
            var reader = new QueryId(authority.queryId());
            service.acquire(published.generation(), reader, session.getUser());
            var readerId = org.pangrova.materialization.api.domain.ReaderId.query(reader);
            var original = commits.flatMap(store -> store.pinnedPublication(published, readerId, session.getUser()));
            if (original.isPresent()) {
                remember(published, original.orElseThrow());
            } else {
                commits.flatMap(store -> store.pinnedGenerationOutput(published, readerId, session.getUser()))
                        .flatMap(output -> new CoordinatorGenerationOutputRetention(catalogs)
                                .restore(published, output, session))
                        .ifPresent(selection -> rememberRetained(published, selection));
            }
        }
    }

    private void remember(PublishedMaterialization published, BaseEvidence evidence) {
        var table = published.physicalTable();
        var physical = new QualifiedTableName(table.catalog(), table.schema(), table.table());
        var previous = outputs.putIfAbsent(physical, evidence);
        if (previous != null && !previous.equals(evidence)) {
            throw MaterializationException.evidenceMismatch("Original pinned output identity changed");
        }
    }

    private void rememberRetained(PublishedMaterialization published,
            CoordinatorGenerationOutputRetention.ReadSelection selection) {
        var table = published.physicalTable();
        var name = new QualifiedTableName(table.catalog(), table.schema(), table.table());
        var previous = retainedOutputs.putIfAbsent(name, selection);
        if (previous != null && !previous.receipt().equals(selection.receipt())) {
            throw MaterializationException.evidenceMismatch("Original retained generation output changed");
        }
    }

    /** Query-local original output selector; source policy and ordinary binding remain with the planner. */
    public Optional<PlanningReadBindingResolver.PinnedPublication> pinnedPublication(QualifiedTableName physical) {
        var retained = retainedOutputs.get(physical);
        if (retained != null) return Optional.of(retained.publication());
        var evidence = outputs.get(physical);
        if (evidence == null) return Optional.empty();
        var deployment = RetainedCatalogDeployment.open(catalogs, physical.catalog(),
                session.getProperties().get("tenant_id")).requireExpected(evidence.identity().catalogSha256());
        return Optional.of(new PlanningReadBindingResolver.PinnedPublication(evidence.publishedSnapshot(), selected -> {
            var identity = selected.schemaIdentity().orElseThrow().tableIdentity();
            if (!MaterializationAdmissionEvidence.physical(deployment.fingerprint(), identity)
                    .equals(evidence.identity())) {
                throw MaterializationException.evidenceMismatch("Selected output differs from the pinned publication");
            }
            deployment.verifyCurrent();
        }));
    }
}
