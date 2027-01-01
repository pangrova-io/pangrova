package org.pangrova.connector.lance;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.catalog.LanceServingSnapshots;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;

import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** Resolves durable historical metadata only after Native proves its exact physical manifest. */
final class LanceSnapshotResolver {
    private final Supplier<LanceCatalogStore> store;
    private final Optional<NativeDatasetControlPlane> control;
    private final String catalog;
    private final String warehouse;

    LanceSnapshotResolver(Supplier<LanceCatalogStore> store, Optional<NativeDatasetControlPlane> control,
            String catalog, String warehouse) {
        this.store = Objects.requireNonNull(store);
        this.control = Objects.requireNonNull(control);
        this.catalog = Objects.requireNonNull(catalog);
        this.warehouse = Objects.requireNonNull(warehouse);
    }

    record Selection(LanceTableHandle table,
            Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> publication,
            Optional<NativeDatasetScanPage> firstPage, boolean extent, boolean servingOrdinary) {
        Selection(LanceTableHandle table,
                Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> publication,
                Optional<NativeDatasetScanPage> firstPage, boolean extent) {
            this(table, publication, firstPage, extent, false);
        }

        Selection {
            Objects.requireNonNull(table, "table");
            Objects.requireNonNull(publication, "publication");
            Objects.requireNonNull(firstPage, "firstPage");
            if (servingOrdinary && (extent || !table.publishedOrdinaryS3())) {
                throw new IllegalArgumentException("Different Lance serving read mode");
            }
            if (publication.isEmpty() && (firstPage.isPresent() || extent || servingOrdinary)) {
                throw new IllegalArgumentException("A first manifest page requires an accepted publication");
            }
        }

        Selection(LanceTableHandle table,
                Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> publication) {
            this(table, publication, Optional.empty(), false);
        }

        Selection(LanceTableHandle table,
                Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> publication,
                Optional<NativeDatasetScanPage> firstPage) {
            this(table, publication, firstPage, false);
        }

        long workUnits() {
            return publication.isEmpty() ? 0 : firstPage.map(NativeDatasetScanPage::totalPartitions).orElse(-1L);
        }

        String sourceIdentity() {
            return publication.map(LanceSnapshotResolver::acceptedReadIdentity).orElseGet(() ->
                    "lance-empty-v1:" + table.tableId() + ":" + table.revision() + ":"
                            + LanceTableHandle.hex(table.schemaFence()));
        }

        boolean matchesSourceIdentity(String identity) {
            // Existing empty read selections can be revalidated using their original identity,
            // but only after select() has established their exact durable definition.
            return sourceIdentity().equals(identity)
                    || (publication.isEmpty() && (table.tableId() + ":0").equals(identity));
        }
    }

    static String acceptedReadIdentity(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot reference) {
        return "lance-v1:" + reference.membershipId() + ":" + LanceTableHandle.hex(reference.manifestSha256());
    }

    LanceTableHandle resolve(ConnectorSession session, LanceTableHandle selector) {
        return originalWriteDefinition(session, selector).orElseGet(() -> select(session, selector).table());
    }

    LanceTableHandle catalogDefinition(ConnectorSession session, LanceTableHandle selector) {
        return originalWriteDefinition(session, selector)
                .orElseGet(() -> exactCatalogSelection(session, selector).table());
    }

    private Optional<LanceTableHandle> originalWriteDefinition(ConnectorSession session, LanceTableHandle selector) {
        if (selector.datasetUri().startsWith("oss://") && selector.version() >= 0
                && catalog.equals(selector.catalog()) && selector.datasetUri().startsWith(warehouse + "/")) {
            var scope = LanceOriginalInputDefinitions.scope(session, selector.catalog(), selector.tenantId(),
                    selector.table());
            if (scope.isPresent()) {
                LanceSessionIdentity.requireTenant(session, selector.tenantId());
                var current = store.get().loadOriginalOssBlobDefinition(scope.orElseThrow());
                if (selector.version() == 0) return Optional.of(requireExactEmptyDefinition(current, selector));
                if (current == null || current.version() != selector.version()
                        || current.revision() != selector.revision() || current.rowCount() != selector.rowCount()
                        || !current.tableId().equals(selector.tableId())
                        || !current.datasetUri().equals(selector.datasetUri())
                        || !MessageDigest.isEqual(current.schemaFence(), selector.schemaFence())
                        || !MessageDigest.isEqual(LanceCatalogStore.state(current).payload(),
                                LanceCatalogStore.state(selector).payload())) {
                    throw new IllegalStateException("Private original OSS Blob APPEND definition is no longer current");
                }
                return Optional.of(current);
            }
        }
        return Optional.empty();
    }

    Selection select(ConnectorSession session, LanceTableHandle selector) {
        return select(session, selector, SplitPlanningBudget.standard());
    }

    Selection select(ConnectorSession session, LanceTableHandle selector, SplitPlanningBudget budget) {
        return select(session, selector, budget, false);
    }

    /** Data selection requires the actual read representation, not merely a verified metadata base. */
    Selection selectData(ConnectorSession session, LanceTableHandle selector) {
        return selectData(session, selector, SplitPlanningBudget.standard());
    }

    Selection selectData(ConnectorSession session, LanceTableHandle selector, SplitPlanningBudget budget) {
        return select(session, selector, budget, true);
    }

    private Selection select(ConnectorSession session, LanceTableHandle selector, SplitPlanningBudget budget,
            boolean dataSelection) {
        budget.check(0);
        var selection = exactCatalogSelection(session, selector);
        if (dataSelection && LanceRealtimeTableDeclaration.declared(selection.table().properties())) {
            throw new UnsupportedOperationException(
                    "Realtime event data requires its immutable retained shard selection");
        }
        if (selection.publication().isEmpty()) {
            return selection;
        }
        var historical = selection.table();
        var evidence = selection.publication().orElseThrow();
        var nativeControl = control.orElseThrow(
                () -> new IllegalStateException("Lance snapshot requires Native control"));
        var page = selection.extent()
                ? nativeControl.scanOriginalExtentPartitions(session, key(historical), evidence,
                        OptionalLong.empty(), 1, budget)
                : selection.servingOrdinary()
                    ? nativeControl.scanOrdinaryPartitions(session, key(historical), evidence, OptionalLong.empty(), 1, budget)
                    : nativeControl.scanPartitions(session, evidence, OptionalLong.empty(), 1, budget);
        if (page.version() != historical.version()
                || !MessageDigest.isEqual(page.schemaFingerprint(), historical.schemaFence())
                || !MessageDigest.isEqual(page.manifestSha256(), evidence.manifestSha256())) {
            throw new IllegalStateException("Lance Native manifest differs from historical publication evidence");
        }
        requireFirstPage(historical, page);
        budget.check(0);
        // The first exact immutable page is useful to split enumeration too.
        // Keep the validated probe instead of requesting it again from the start.
        return new Selection(historical, selection.publication(), Optional.of(page), selection.extent(),
                selection.servingOrdinary());
    }

    record DeclaredSelection(Selection selection, NativeDatasetControlPlane.RetainedReadWorker worker) {}

    Optional<DeclaredSelection> declareRetainedPartition(ConnectorSession session, LanceTableHandle selector,
            SplitPlanningBudget budget) {
        if (selector.version() <= 0 || !selector.datasetUri().startsWith("oss://") || control.isEmpty()) {
            return Optional.empty();
        }
        budget.check(0);
        var typed = typedExtentSelection(session, selector);
        var exact = typed.orElseGet(() -> exactLegacyCatalogSelection(session, selector));
        if (LanceRealtimeTableDeclaration.declared(exact.table().properties())) return Optional.empty();
        var worker = typed.isPresent()
                ? control.orElseThrow().retainedExtentDeclarationWorker(session, key(exact.table()),
                        exact.publication().orElseThrow(), exact.table().tableIdentity().orElseThrow())
                : exact.publication().flatMap(publication ->
                        control.orElseThrow().retainedPartitionDeclarationWorker(session, publication));
        budget.check(0);
        return worker.map(target -> new DeclaredSelection(exact, target));
    }

    record HeldSelection(Selection selected, NativeDatasetControlPlane.RetainedPartitionCursor cursor) {}

    Optional<HeldSelection> selectHeld(ConnectorSession session, LanceTableHandle selector,
            org.pangrova.connector.api.index.SnapshotPinOwner owner, SplitPlanningBudget budget) {
        if (!owner.isTrainingDataset() || !selector.datasetUri().startsWith("oss://")) return Optional.empty();
        budget.check(0);
        var typed = typedExtentSelection(session, selector);
        var exact = typed.orElseGet(() -> exactLegacyCatalogSelection(session, selector));
        if (exact.publication().isEmpty() || LanceRealtimeTableDeclaration.declared(exact.table().properties())) {
            return Optional.empty();
        }
        var source = exact.publication().orElseThrow();
        var key = key(exact.table());
        var typedWorker = typed.map(ignored -> control.orElseThrow().retainedExtentDeclarationWorker(
                session, key, source, exact.table().tableIdentity().orElseThrow())
                .orElseThrow(() -> new IllegalStateException("Original typed retained partition Worker unavailable")));
        return control.flatMap(nativeControl -> nativeControl.openRetainedPartitionCursor(session, key, owner, source))
                .map(cursor -> {
                    typedWorker.ifPresent(cursor::requireWorker);
                    var page = cursor.page(OptionalLong.empty(), 1, budget);
                    if (page.version() != exact.table().version()
                            || !MessageDigest.isEqual(page.schemaFingerprint(), exact.table().schemaFence())
                            || !MessageDigest.isEqual(page.manifestSha256(), source.manifestSha256())) {
                        throw new IllegalStateException("Held Lance manifest differs from its accepted publication");
                    }
                    requireFirstPage(exact.table(), page);
                    budget.check(page.totalPartitions());
                    return new HeldSelection(
                            new Selection(exact.table(), exact.publication(), Optional.of(page), exact.extent()),
                            cursor);
                });
    }

    /** Direct SQL proves its exact typed source from metadata before the ordinary scan or OSS legacy definition. */
    Optional<Selection> originalTypedBlobReadSelection(ConnectorSession session, LanceTableHandle table, long version) {
        if (version <= 0 || !LanceManagedBlobDeclaration.declared(table.properties())) return Optional.empty();
        LanceOriginalInputDefinitions.require(session, table.catalog(), table.tenantId(), table.table());
        return typedExtentSelection(session,
                (LanceTableHandle) table.withTimeTravelSnapshot(Long.toString(version)));
    }

    private Optional<Selection> typedExtentSelection(ConnectorSession session, LanceTableHandle selector) {
        if (selector.version() <= 0
                || !(selector.datasetUri().startsWith("oss://") || selector.datasetUri().startsWith("s3://"))
                || !LanceManagedBlobDeclaration.declared(selector.properties())
                || !(store.get().retentionAuthority() instanceof SourceExactClosureAuthority exact)) {
            return Optional.empty();
        }
        requireSelectorScope(session, selector);
        var query = session.getQueryAuthority().filter(owner -> !owner.isClosed());
        if (query.isEmpty()) return Optional.empty();
        var scope = new OriginalInputDefinitionScope(query.orElseThrow().queryId(), selector.tenantId(),
                new QualifiedTableName(selector.catalog(), selector.table().schema(), selector.table().table()));
        // The generic historical snapshot uses the ordinary S3 scope resolver. Observe the actual
        // typed OSS accepted publication first; never try a legacy snapshot for a known extent.
        return exact.retainedExtentTrainingDeclaration(scope, selector.version(),
                selector.tableIdentity().orElseThrow()).map(held -> {
                    var source = held.snapshot();
                    var historical = LanceCatalogStore.decode(source.table());
                    requireHistoricalIdentity(historical, selector);
                    if (!historical.tableIdentity().equals(selector.tableIdentity())
                            || !SourceRetentionIdentity.from(source.reference()).equals(held.closure().publication())) {
                        throw new IllegalStateException("Typed retained partition differs from its exact history");
                    }
                    return new Selection(historical, Optional.of(source.reference()), Optional.empty(), true);
                });
    }

    private static SourceTableKey key(LanceTableHandle table) {
        return new SourceTableKey(table.tenantId(), table.table());
    }

    static void requireFirstPage(LanceTableHandle table, NativeDatasetScanPage page) {
        requireFirstPage(table.rowCount(), page);
    }

    static void requireFirstPage(long acceptedRows,
            org.pangrova.connector.api.metadata.NativeDatasetScanPage page) {
        long total = page.totalPartitions();
        int count = page.partitions().size();
        if (count != Math.min(1, total) || page.nextAfter().isPresent() != (total > 1)) {
            throw new IllegalStateException("Lance initial manifest page differs from exact partition count");
        }
        var first = count == 0 ? null : page.partitions().get(0);
        long rows = first == null ? 0 : first.visibleRows().orElse(first.physicalRows());
        if (rows > acceptedRows || (total <= 1 && rows != acceptedRows)) {
            throw new IllegalStateException(first != null && first.visibleRows().isPresent()
                    ? "Lance initial manifest page differs from accepted visible rows"
                    : "Lance initial manifest page differs from accepted physical rows");
        }
    }

    /** Require the original scoped membership without issuing another Native partition scan. */
    boolean hasScopedPublication(ConnectorSession session, LanceTableHandle selector, String identity) {
        var observed = exactCatalogSelection(session, selector);
        return observed.table().equals(selector) && observed.matchesSourceIdentity(identity)
                && observed.publication().filter(item -> !item.exactRevisionScopeSha256().isEmpty()).isPresent();
    }

    Optional<Selection> currentOssMutationTarget(ConnectorSession session,
            org.pangrova.connector.api.metadata.table.SchemaTableName table) {
        if (!warehouse.startsWith("oss://") || session.getQueryAuthority().isEmpty()) return Optional.empty();
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(LanceSessionIdentity.tenant(session), table);
        return control.flatMap(owner -> owner.originalOssStableMutationTarget(session, key)).map(source -> {
            var current = LanceCatalogStore.decode(source.table());
            if (!source.table().key().equals(key) || !current.catalog().equals(catalog)
                    || !current.datasetUri().startsWith(warehouse + "/") || !current.supportsStableRowUpdate()
                    || !current.datasetUri().equals(source.reference().datasetUri())
                    || current.version() != source.reference().version()
                    || !current.tableId().equals(source.reference().tableId())
                    || !MessageDigest.isEqual(current.schemaFence(), source.reference().schemaSha256())) {
                throw new IllegalStateException("Original OSS mutation target changed");
            }
            return new Selection(current, Optional.of(source.reference()));
        });
    }

    Optional<Selection> currentOssScalarIndexTarget(ConnectorSession session,
            org.pangrova.connector.api.metadata.table.SchemaTableName table) {
        if (!warehouse.startsWith("oss://") || session.getQueryAuthority().isEmpty()) return Optional.empty();
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(LanceSessionIdentity.tenant(session), table);
        return scalarTarget(key, control.flatMap(owner -> owner.originalOssScalarIndexTarget(session, key)));
    }

    Optional<Selection> observedOssScalarRead(ConnectorSession session,
            org.pangrova.connector.api.metadata.table.SchemaTableName table) {
        if (!warehouse.startsWith("oss://") || session.getQueryAuthority().isEmpty()) return Optional.empty();
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(LanceSessionIdentity.tenant(session), table);
        return scalarTarget(key, control.flatMap(owner -> owner.observedOssScalarRead(session, key)));
    }

    private Optional<Selection> scalarTarget(org.pangrova.connector.api.metadata.SourceTableKey key,
            Optional<org.pangrova.connector.api.metadata.SourceSnapshot> target) {
        return target.map(source -> {
            var current = LanceCatalogStore.decode(source.table());
            if (!source.table().key().equals(key) || !current.catalog().equals(catalog)
                    || !current.datasetUri().startsWith(warehouse + "/") || !current.requiresStableRowIdentity()
                    || !current.datasetUri().equals(source.reference().datasetUri())
                    || current.version() != source.reference().version()
                    || !current.tableId().equals(source.reference().tableId())
                    || !MessageDigest.isEqual(current.schemaFence(), source.reference().schemaSha256())) {
                throw new IllegalStateException("Original OSS scalar target changed");
            }
            return new Selection(current, Optional.of(source.reference()));
        });
    }

    /** Only absence of this provider permits another catalog implementation to resolve a name. */
    Optional<Selection> servingOrdinary(ConnectorSession session, SourceTableKey key, long version) {
        if (!warehouse.startsWith("s3://")
                || !(store.get().retentionAuthority() instanceof LanceServingSnapshots serving)) {
            return Optional.empty();
        }
        LanceSessionIdentity.requireTenant(session, key.tenant());
        if (session.getQueryAuthority().isEmpty() || !session.getCatalog().equals(Optional.of(catalog))) {
            throw new SecurityException("S3 Lance snapshots require the owning SQL session");
        }
        var snapshot = serving.ordinarySnapshot(session, key, version);
        var table = LanceCatalogStore.decode(snapshot.table());
        var reference = snapshot.reference();
        requireSelectorScope(session, table);
        if (!key.equals(snapshot.table().key()) || !table.publishedOrdinaryS3()
                || version != 0 && table.version() != version
                || !catalog.equals(reference.deployment().catalog()) || !key.tenant().equals(reference.tenant())
                || !table.datasetUri().equals(reference.datasetUri()) || !table.tableId().equals(reference.tableId())
                || reference.generation() != snapshot.table().generation() || reference.version() != table.version()
                || reference.exactRevisionScopeSha256().isEmpty()
                || !MessageDigest.isEqual(reference.schemaSha256(), table.schemaFence())) {
            throw new SecurityException("Lance serving read differs from the selected publication");
        }
        return Optional.of(new Selection(table, Optional.of(reference), Optional.empty(), false, true));
    }

    private Selection exactCatalogSelection(ConnectorSession session, LanceTableHandle selector) {
        if (selector.publishedOrdinaryS3()) {
            requireSelectorScope(session, selector);
            var serving = servingOrdinary(session, key(selector), selector.version());
            if (serving.isPresent()) {
                var exact = serving.orElseThrow();
                requireHistoricalIdentity(exact.table(), selector);
                return exact;
            }
        }
        return typedExtentSelection(session, selector).orElseGet(() -> exactLegacyCatalogSelection(session, selector));
    }

    private void requireSelectorScope(ConnectorSession session, LanceTableHandle selector) {
        if (!catalog.equals(selector.catalog()) || !selector.datasetUri().startsWith(warehouse + "/")) {
            throw new IllegalArgumentException("Lance snapshot belongs to another catalog or warehouse");
        }
        LanceSessionIdentity.requireTenant(session, selector.tenantId());
    }

    private Selection exactLegacyCatalogSelection(ConnectorSession session, LanceTableHandle selector) {
        requireSelectorScope(session, selector);
        var authority = store.get();
        if (selector.datasetUri().startsWith("oss://") && selector.supportsStableRowUpdate()) {
            var admitted = currentOssMutationTarget(session, selector.table());
            if (admitted.isPresent()) {
                var exact = admitted.orElseThrow();
                if (!exact.table().equals(selector)) {
                    throw new IllegalStateException("Only the current exact OSS mutation parent is eligible");
                }
                return exact;
            }
        }
        if (selector.datasetUri().startsWith("oss://") && selector.requiresStableRowIdentity()) {
            var scalar = observedOssScalarRead(session, selector.table())
                    .or(() -> currentOssScalarIndexTarget(session, selector.table()));
            if (scalar.isPresent()) {
                if (!scalar.orElseThrow().table().equals(selector)) {
                    throw new IllegalStateException("Original OSS scalar parent changed");
                }
                return scalar.orElseThrow();
            }
        }
        var current = authority.load(selector.catalog(), selector.tenantId(), selector.table());
        if (current == null || !current.tableId().equals(selector.tableId())
                || !current.datasetUri().equals(selector.datasetUri())) {
            throw new IllegalStateException("Lance snapshot table incarnation is no longer visible");
        }
        if (selector.version() == 0) {
            return new Selection(selectEmpty(authority, current, selector), Optional.empty());
        }
        var evidence = authority.loadSnapshot(selector);
        var historical = evidence.table();
        requireHistoricalIdentity(historical, selector);
        return new Selection(historical, Optional.of(evidence.reference()));
    }

    private static LanceTableHandle selectEmpty(LanceCatalogStore authority,
            LanceTableHandle current, LanceTableHandle selector) {
        if (current.version() == 0) {
            return requireExactEmptyDefinition(current, selector);
        }
        // The first accepted publication preserves the exact preceding definition and
        // advances its catalog revision once. It alone can prove that version-zero
        // definition after publication. Earlier replaced definitions have no durable
        // history; never reconstruct one from the caller or the latest schema.
        var firstSelector = (LanceTableHandle) current.withTimeTravelSnapshot("1");
        var first = authority.loadSnapshot(firstSelector).table();
        requireHistoricalIdentity(first, firstSelector);
        if (first.revision() <= 1) {
            throw new IllegalStateException("Lance first publication has no preceding definition");
        }
        var preceding = new LanceTableHandle(first.catalog(), first.tenantId(), first.table(), first.tableId(),
                first.datasetUri(), first.columns(), first.properties(), first.schemaFence(),
                0, first.revision() - 1, 0);
        return requireExactEmptyDefinition(preceding, selector);
    }

    static LanceTableHandle requireExactEmptyDefinition(LanceTableHandle authority, LanceTableHandle selector) {
        if (authority == null || authority.version() != 0 || authority.rowCount() != 0
                || selector.version() != 0 || selector.rowCount() != 0
                || !Arrays.equals(LanceCatalogStore.state(authority).payload(),
                        LanceCatalogStore.state(selector).payload())) {
            throw new IllegalStateException("Unpublished Lance definition is stale or lacks exact durable evidence");
        }
        return authority;
    }

    private static void requireHistoricalIdentity(
            LanceTableHandle historical, LanceTableHandle selector) {
        if (!historical.catalog().equals(selector.catalog())
                || !historical.tenantId().equals(selector.tenantId())
                || !historical.table().equals(selector.table())
                || !historical.tableId().equals(selector.tableId())
                || !historical.datasetUri().equals(selector.datasetUri())
                || historical.version() != selector.version()) {
            throw new IllegalStateException("Lance historical publication identity mismatch");
        }
    }
}
