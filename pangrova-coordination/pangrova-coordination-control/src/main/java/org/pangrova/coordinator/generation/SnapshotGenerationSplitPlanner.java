package org.pangrova.coordinator.generation;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.NativeSplitAuthorizer;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Enumerates the exact canonical splits of one immutable source snapshot.
 *
 * <p>This is a control-plane component: it persists split descriptors only and
 * never reads source rows.  Its one-object/one-split invariant is required by
 * source-scoped artifact publication and by physical row-position locators.
 * Connectors that cannot preserve that identity fail closed.</p>
 */
public final class SnapshotGenerationSplitPlanner {

    public static final String EMPTY_SNAPSHOT =
            org.pangrova.generation.api.dependency.GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT;

    private static final int MAX_SPLITS = 1_000_000;
    private static final Duration ENUMERATION_TIMEOUT = Duration.ofMinutes(5);

    private final CatalogRegistry catalogs;

    public SnapshotGenerationSplitPlanner(CatalogRegistry catalogRegistry) {
        catalogs = Objects.requireNonNull(catalogRegistry, "catalogRegistry must not be null");
    }

    /** Exact read and owning deployment used by both compilation and split enumeration. */
    public record ProtectedSource(RetainedCatalogDeployment deployment, ConnectorReadSelection read) {}

    /** Resolve the historical selector before any planner access can bind the current head. */
    public ProtectedSource selectProtected(QualifiedTableName source, String snapshot, ConnectorSession session) {
        var deployment = RetainedCatalogDeployment.open(catalogs, source.catalog(),
                session.getProperties().get("tenant_id"));
        var metadata = deployment.queryCatalog(session).metadata();
        var pinned = ProtectedSourceSchemaVerifier.selectCompatible(source, snapshot, session, metadata);
        var selected = metadata.bindRead(session, pinned);
        if (selected.state() != ReadSnapshotState.SNAPSHOT
                || !Long.toString(selected.snapshotId().orElseThrow()).equals(snapshot)) {
            throw validation("Feature source did not select its requested snapshot");
        }
        deployment.verifyCurrent();
        return new ProtectedSource(deployment, selected);
    }

    /**
     * Enumerates a protected compilation's exact selected read, never a second logical-name/time-travel lookup.
     * The caller retains its physical source owner and rechecks that ownership before publishing the job.
     */
    public List<GenerationSplit> enumerateSelected(QualifiedTableName table, String snapshotToken,
            ConnectorSession session, ConnectorReadSelection selected, RetainedCatalogDeployment deployment) {
        return enumerateSelected(table, snapshotToken, session, selected, deployment, selectedBudget());
    }

    /** One deadline, split capacity and metadata-byte budget across all sources of a protected export. */
    public static SplitPlanningBudget selectedBudget() {
        return new SplitPlanningBudget(System.nanoTime() + ENUMERATION_TIMEOUT.toNanos(), MAX_SPLITS);
    }

    /** Enumerates the selected retained source with a shared planning budget. */
    public List<GenerationSplit> enumerateSelected(QualifiedTableName table, String snapshotToken,
            ConnectorSession session, ConnectorReadSelection selected, RetainedCatalogDeployment deployment,
            SplitPlanningBudget budget) {
        var owned = deployment.queryCatalog(session);
        var catalog = owned.handle();
        var descriptor = catalog.getDescriptor();
        if (!table.catalog().equals(session.getCatalog().orElse(null))
                || !table.schema().equals(session.getSchema().orElse(null))
                || !table.catalog().equals(descriptor.name())
                || !selected.declaration().metadata().table().equals(new SchemaTableName(table.schema(), table.table()))
                || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || selected.state() != ReadSnapshotState.SNAPSHOT
                || selected.handle().incrementalRange().isPresent()
                || !Long.toString(selected.snapshotId().orElseThrow()).equals(snapshotToken)) {
            throw validation("Protected artifact split selection differs from its exact source snapshot");
        }
        deployment.verifyCurrent();
        var metadata = owned.metadata();
        metadata.validateReadBinding(session, selected);
        var authorizer = NativeSplitAuthorizer.prepare(catalog, session);
        var expectedCatalog = CatalogExecutionBindingFactory.from(descriptor);
        List<GenerationSplit> result = new ArrayList<>();
        Set<String> objectIds = new HashSet<>();
        var source = catalog.getSplitManager().getBoundSplits(ConnectorTransactionHandle.empty(), session, metadata,
                selected, DynamicFilter.ALL, Constraint.EMPTY, budget);
        SplitFetcher.visitBoundSource(source, budget, authorizer::bind, connectorSplit -> {
            DataSplit split = canonicalSplit(connectorSplit);
            if (!split.getSourceId().equals(table.toString())
                    || !split.getConnectorId().equals(descriptor.provider())
                    || (split.hasCatalog() && !split.getCatalog().equals(expectedCatalog))) {
                throw validation("Protected artifact split differs from its exact source deployment");
            }
            result.add(canonicalGenerationSplit(split, snapshotToken, objectIds));
        });
        metadata.validateReadBinding(session, selected);
        deployment.verifyCurrent();
        return List.copyOf(result);
    }

    private static DataSplit canonicalSplit(ConnectorSplit connectorSplit) {
        try {
            return org.pangrova.protocol.source.CanonicalConnectorSplit.from(connectorSplit);
        } catch (IllegalArgumentException failure) {
            throw validation("Connector split has no canonical v2 DataSplit", failure);
        }
    }

    /** Qualifies one selected physical object within its existing source-local generation allocation. */
    @org.pangrova.common.api.annotation.Internal
    public static GenerationSplit canonicalGenerationSplit(
            DataSplit split, String snapshotToken, Set<String> objectIds) {
        if (!split.getUnknownFields().asMap().isEmpty()
                || split.getSplitId().isBlank()
                || split.getConnectorId().isBlank()
                || split.getDataObjectId().isBlank()
                || split.getOpaqueLocation().isBlank()
                || !split.getSourceSnapshot().equals(snapshotToken)) {
            throw validation("Connector split identity does not match the pinned snapshot");
        }
        FileSplitDetail detail = DataSplitProtoCodec.fileDetail(split);
        if (detail.hasPaimon()
                && (detail.getPaimon().getNeedsMerge()
                || detail.getPaimon().getLsmLevelsCount() > 1)) {
            throw validation(
                    "Paimon MOR splits require a primary-key row locator; "
                            + "physical-position artifact publication is unsafe");
        }
        if (!objectIds.add(split.getDataObjectId())) {
            throw validation(
                    "One source object produced multiple build splits; "
                            + "segment identity must be explicit before distributed publication");
        }
        return GenerationSplit.of(split.getDataObjectId(), split.toByteArray());
    }

    private static PangrovaException validation(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }

    private static PangrovaException validation(String message, Throwable failure) {
        return new PangrovaException(
                PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message, failure);
    }
}
