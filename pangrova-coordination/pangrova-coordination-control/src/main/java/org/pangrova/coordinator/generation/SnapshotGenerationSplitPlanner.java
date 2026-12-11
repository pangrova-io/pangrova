package org.pangrova.coordinator.generation;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.NativeSplitAuthorizer;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.metadata.api.catalog.CatalogHandle;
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
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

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

    private final Function<String, CatalogHandle> catalogLookup;

    public SnapshotGenerationSplitPlanner(CatalogRegistry catalogRegistry) {
        this(Objects.requireNonNull(
                catalogRegistry, "catalogRegistry must not be null")::getCatalog);
    }

    SnapshotGenerationSplitPlanner(Function<String, CatalogHandle> catalogLookup) {
        this.catalogLookup = Objects.requireNonNull(
                catalogLookup, "catalogLookup must not be null");
    }

    /** Returns stable, checksummed v2 split descriptors for the requested snapshot. */
    public List<GenerationSplit> enumerate(
            QualifiedTableName table,
            String snapshotToken,
            ConnectorSession session) {
        Objects.requireNonNull(table, "table must not be null");
        Objects.requireNonNull(session, "session must not be null");
        if (snapshotToken == null || snapshotToken.isBlank()) {
            throw validation("Native artifact build requires an immutable snapshot token");
        }
        if (EMPTY_SNAPSHOT.equals(snapshotToken)) {
            return List.of();
        }
        CatalogHandle catalog = Objects.requireNonNull(
                catalogLookup.apply(table.catalog()),
                "catalog lookup returned null for " + table.catalog());
        ConnectorMetadata metadata = catalog.getMetadata(session);
        ConnectorTableHandle current = metadata.getTableHandle(
                session, new SchemaTableName(table.schema(), table.table()));
        if (current == null) {
            throw validation("Table disappeared while planning artifact build: " + table);
        }
        ConnectorTableHandle pinned = current.withTimeTravelSnapshot(snapshotToken);
        if (pinned == current) {
            throw validation(
                    "Connector did not produce a snapshot-pinned table handle for " + table);
        }
        return drain(catalog, session, pinned, snapshotToken);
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

    private static List<GenerationSplit> drain(
            CatalogHandle catalog,
            ConnectorSession session,
            ConnectorTableHandle pinned,
            String snapshotToken) {
        var nativeBinding = NativeSplitAuthorizer.prepare(catalog, session);
        ConnectorSplitSource source = catalog.getSplitManager().getSplits(
                ConnectorTransactionHandle.empty(),
                session,
                pinned,
                DynamicFilter.ALL,
                Constraint.EMPTY);
        List<GenerationSplit> result = new ArrayList<>();
        Set<String> objectIds = new HashSet<>();
        long deadline = System.nanoTime() + ENUMERATION_TIMEOUT.toNanos();
        try {
            while (!source.isFinished()) {
                if (System.nanoTime() > deadline) {
                    throw validation(
                            "Snapshot split enumeration exceeded " + ENUMERATION_TIMEOUT);
                }
                List<ConnectorSplit> batch = source.getNextBatch(1_000);
                if (batch.isEmpty() && !source.isFinished()) {
                    throw validation("Connector returned an empty non-terminal split batch");
                }
                for (ConnectorSplit split : batch) {
                    result.add(validateSplit(
                            nativeBinding.bind(split), snapshotToken, objectIds));
                    if (result.size() > MAX_SPLITS) {
                        throw validation(
                                "Snapshot exceeds the durable split planning limit: "
                                        + MAX_SPLITS);
                    }
                }
            }
        } finally {
            source.close();
        }
        return List.copyOf(result);
    }

    private static GenerationSplit validateSplit(
            ConnectorSplit connectorSplit,
            String snapshotToken,
            Set<String> objectIds) {
        return canonicalGenerationSplit(canonicalSplit(connectorSplit), snapshotToken, objectIds);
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
