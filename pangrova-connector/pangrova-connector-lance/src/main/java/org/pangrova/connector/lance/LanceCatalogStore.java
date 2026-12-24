package org.pangrova.connector.lance;

import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceSourceDefinitions;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;

import org.pangrova.connector.api.metadata.SourceTableKey;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/** Format codec over the sole metadata source authority; this connector never opens a JDBC connection. */
final class LanceCatalogStore {
    private final ManagedSourceCatalog authority;
    private final int pageBound;

    LanceCatalogStore(ManagedSourceCatalog authority) {
        this(authority, ManagedSourceCatalog.MAX_LISTING_PAGE);
    }

    LanceCatalogStore(ManagedSourceCatalog authority, int pageBound) {
        this.authority = java.util.Objects.requireNonNull(authority);
        this.pageBound = ManagedSourceCatalog.requireListingPage(pageBound);
    }

    void createSchema(String catalog, String tenant, String schema) {
        requireCatalog(catalog);
        requireSchema(schema);
        authority.createSchema(tenant, schema);
    }

    boolean createSchemaIfAbsent(String catalog, String tenant, String schema) {
        requireCatalog(catalog);
        requireSchema(schema);
        return authority.createSchemaIfAbsent(tenant, schema);
    }

    void dropSchema(String catalog, String tenant, String schema) {
        requireCatalog(catalog);
        requireSchema(schema);
        authority.dropSchema(tenant, schema);
    }

    /** Reads every schema page without ever holding more than one bounded page per authority read. */
    List<String> listSchemas(String catalog, String tenant) {
        requireCatalog(catalog);
        List<String> values = new java.util.ArrayList<>();
        String after = "";
        while (true) {
            List<String> page = authority.listSchemas(tenant, after, pageBound);
            values.addAll(page);
            if (page.size() < pageBound) {
                return List.copyOf(values);
            }
            after = page.get(page.size() - 1);
        }
    }

    boolean schemaExists(String catalog, String tenant, String schema) {
        requireCatalog(catalog);
        requireSchema(schema);
        return authority.schemaExists(tenant, schema);
    }

    /** Reads every table page, pushing the optional schema restriction into the authority read. */
    List<SchemaTableName> list(String catalog, String tenant, Optional<String> schema) {
        requireCatalog(catalog);
        List<SchemaTableName> values = new java.util.ArrayList<>();
        SchemaTableName after = new SchemaTableName("", "");
        while (true) {
            List<SchemaTableName> page = authority.listTables(tenant, schema, after, pageBound);
            values.addAll(page);
            if (page.size() < pageBound) {
                return List.copyOf(values);
            }
            after = page.get(page.size() - 1);
        }
    }

    void create(LanceTableHandle table) {
        requireCatalog(table.catalog());
        authority.create(state(table));
    }

    void createOriginalBlob(LanceTableHandle table,
            org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation input,
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        requireCatalog(table.catalog());
        if (!(authority instanceof LanceSourceDefinitions.Blob original)) {
            throw new IllegalStateException("Private initial OSS Blob definition owner is unavailable");
        }
        original.createInitialOssBlobDefinition(scope, state(table), input);
    }

    LanceTableHandle loadOriginalOssBlobDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        requireCatalog(scope.table().catalog());
        if (!(authority instanceof LanceSourceDefinitions.Blob original)) {
            throw new IllegalStateException("Private initial OSS Blob definition owner is unavailable");
        }
        // The production original exact owner distinguishes the typed positive definition explicitly.
        // Older connector implementations without that capability keep their original legacy contract;
        // a failure of a present typed owner is never caught or interpreted as absence.
        var append = authority instanceof org.pangrova.protocol.catalog.SourceExactClosureAuthority exact
                ? exact.currentOriginalBlobAppendBase(scope).map(value -> value.snapshot().table())
                : original.loadOriginalOssBlobAppendDefinition(scope).map(SourceSnapshot::table);
        var table = append.map(LanceCatalogStore::decode).orElseGet(() ->
                original.loadInitialOssBlobDefinition(scope).map(LanceCatalogStore::decode).orElse(null));
        if (table != null) {
            LanceManagedBlobDeclaration.qualifiedWriteColumns(table.properties(), table.columns());
        }
        return table;
    }

    /** One current accepted original Blob owner, explicit profile for either remote provider. */
    org.pangrova.protocol.catalog.SourceExactClosureAuthority.OriginalBlobAppendBase originalBlobAppendBase(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, LanceTableHandle table) {
        requireCatalog(scope.table().catalog());
        if (!(authority instanceof org.pangrova.protocol.catalog.SourceExactClosureAuthority exact)) {
            throw new IllegalStateException("Original Blob APPEND profile owner is unavailable");
        }
        var base = exact.originalBlobAppendBase(scope, state(table));
        if (!table.equals(decode(base.snapshot().table()))) {
            throw new IllegalStateException("Original Blob APPEND profile differs from the exact selected table");
        }
        return base;
    }

    Snapshot originalOssBlobAppendDefinition(org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            LanceTableHandle table) {
        requireCatalog(scope.table().catalog());
        if (!(authority instanceof LanceSourceDefinitions.Blob original)) {
            throw new IllegalStateException("Private original OSS Blob APPEND definition owner is unavailable");
        }
        var accepted = original.loadOriginalOssBlobAppendDefinition(scope).orElseThrow();
        var base = accepted.table();
        var expected = state(table);
        if (!base.key().equals(expected.key()) || !base.tableId().equals(expected.tableId())
                || !base.datasetUri().equals(expected.datasetUri()) || base.version() != expected.version()
                || base.generation() != expected.generation() || base.revision() != expected.revision()
                || base.rows() != expected.rows() || !java.security.MessageDigest.isEqual(
                        base.schemaSha256(), expected.schemaSha256())
                || !java.security.MessageDigest.isEqual(expected.payload(), base.payload())) {
            throw new IllegalArgumentException("Original OSS Blob APPEND definition is no longer current");
        }
        return new Snapshot(decode(accepted.table()), accepted.reference());
    }

    Snapshot originalOssBlobReadDefinition(org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            LanceTableHandle table, long version) {
        requireCatalog(scope.table().catalog());
        if (!(authority instanceof LanceSourceDefinitions.Blob original)) {
            throw new IllegalStateException("Private original OSS Blob read definition owner is unavailable");
        }
        var accepted = original.reopenOriginalOssBlobReadDefinition(scope, version);
        var ref = accepted.reference();
        if (!ref.tableId().equals(table.tableId()) || !ref.datasetUri().equals(table.datasetUri())
                || !ref.tenant().equals(table.tenantId()) || ref.version() != version) {
            throw new IllegalArgumentException("Historical OSS Blob definition differs from its original table");
        }
        var decoded = decode(accepted.table());
        LanceManagedBlobDeclaration.qualifiedWriteColumns(decoded.properties(), decoded.columns());
        return new Snapshot(decoded, ref);
    }

    void replaceUnpublishedDefinition(LanceTableHandle expected, LanceTableHandle next) {
        requireCatalog(expected.catalog());
        requireCatalog(next.catalog());
        authority.replaceUnpublishedDefinition(state(expected), state(next));
    }

    LanceTableHandle load(String catalog, String tenant, SchemaTableName table) {
        requireCatalog(catalog);
        return authority.load(new SourceTableKey(tenant, table))
                .map(LanceCatalogStore::decode).orElse(null);
    }

    void drop(LanceTableHandle table) {
        requireCatalog(table.catalog());
        authority.drop(state(table));
    }

    ManagedSourceCatalog retentionAuthority() { return authority; }

    Optional<LanceTableHandle> findOriginalOssMaintenanceHead(String catalog, String tenant, SchemaTableName table,
            String registeredTableId, String registeredLocation) {
        requireCatalog(catalog);
        if (!(authority instanceof LanceCompactionAuthority.Provider provider)) return Optional.empty();
        return provider.lanceCompactionAuthority().findOriginalOssMaintenanceHead(
                new SourceTableKey(tenant, table), registeredTableId, registeredLocation)
                .map(head -> decode(head.table()));
    }

    // A candidate only: the recorded owner independently rechecks the original run and source
    // before it opens the official Native planner. This method grants no Worker or catalog access.
    Optional<LanceTableHandle> ordinaryCompactionSource(LanceTableHandle selected) {
        requireCatalog(selected.catalog());
        if (!(authority instanceof LanceCompactionAuthority.Provider provider)
                || !(authority instanceof AcceptedSourceClosure.Lookup exact)) {
            return Optional.empty();
        }
        boolean oss = selected.datasetUri().startsWith("oss://");
        var current = oss ? selected : load(selected.catalog(), selected.tenantId(), selected.table());
        if (!selected.equals(current)) return Optional.empty();
        var retained = oss ? reopenOrdinaryOssCompactionSource(provider, current) : null;
        var snapshot = retained == null ? loadSnapshot(current) : decodeMaintenanceSnapshot(retained);
        var reference = snapshot.reference();
        if (!current.equals(snapshot.table()) || !authority.deployment().equals(reference.deployment())
                || !current.tableId().equals(reference.tableId()) || !current.tenantId().equals(reference.tenant())
                || !current.datasetUri().equals(reference.datasetUri()) || current.version() != reference.version()
                || !java.security.MessageDigest.isEqual(current.schemaFence(), reference.schemaSha256())
                || reference.exactRevisionScopeSha256().isEmpty() || !"V2".equals(reference.namingScheme())) {
            return Optional.empty();
        }
        var sealed = retained == null ? exact.acceptedExactClosure(reference) : Optional.of(retained.closure());
        return sealed.filter(closure ->
                closure.profile() == AcceptedSourceClosure.Profile.LEGACY
                        && SourceRetentionIdentity.from(reference).equals(closure.publication())
                        && closure.dataObjects() > 0
                        && closure.dataObjects() <= AcceptedSourceClosure.Lookup.MAX_SELECTED_MEMBERS)
                .map(ignored -> snapshot.table());
    }

    Optional<LanceTableHandle> originalOssCompactionTarget(LanceTableHandle selected) {
        requireCatalog(selected.catalog());
        if (!(authority instanceof LanceCompactionAuthority.Provider provider)) return Optional.empty();
        var verified = decodeMaintenanceSnapshot(reopenOrdinaryOssCompactionSource(provider, selected));
        return selected.equals(verified.table()) && authority.deployment().equals(verified.reference().deployment())
                ? Optional.of(verified.table()) : Optional.empty();
    }

    private static LanceCompactionAuthority.SealedOssMaintenanceSource reopenOrdinaryOssCompactionSource(
            LanceCompactionAuthority.Provider provider, LanceTableHandle selected) {
        return provider.lanceCompactionAuthority().reopenOriginalOssMaintenanceSource(
                new LanceCompactionAuthority.OssMaintenanceSource(new SourceTableKey(selected.tenantId(),
                        selected.table()), selected.tableIdentity().orElseThrow(),
                        LanceReadSelection.version(selected).token()));
    }

    private static Snapshot decodeMaintenanceSnapshot(LanceCompactionAuthority.SealedOssMaintenanceSource source) {
        return new Snapshot(decode(source.snapshot().table()), source.snapshot().reference());
    }

    org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata.InvalidatedBtree invalidatedBtree(
            LanceTableHandle table, String name) {
        requireCatalog(table.catalog());
        if (!(authority instanceof LanceSourceDefinitions.BtreeInvalidation indices)) {
            throw new UnsupportedOperationException("Original scalar index authority is unavailable");
        }
        var selected = state(table);
        return indices.requireInvalidatedBtree(authority.snapshot(selected), name);
    }

    Snapshot loadSnapshot(LanceTableHandle selector) {
        requireCatalog(selector.catalog());
        var snapshot = authority.snapshot(state(selector));
        return new Snapshot(decode(snapshot.table()), snapshot.reference());
    }

    /** Reopen only a catalog-observed first merge, never an ordinary append with the same table shape. */
    Optional<AcceptedSourceSnapshot> reopenRealtimeMergedBase(LanceTableHandle selected) {
        if (!LanceRealtimeTableDeclaration.mergedCandidate(selected)
                || !(authority instanceof LanceSourceDefinitions.RealtimeMergedBase merged)
                || !(authority instanceof AcceptedSourceClosure.Lookup exact)) {
            return Optional.empty();
        }
        requireCatalog(selected.catalog());
        return merged.reopenRealtimeMergedBase(state(selected)).map(snapshot -> {
            var reference = snapshot.reference();
            if (!selected.equals(decode(snapshot.table())) || !authority.deployment().equals(reference.deployment())
                    || !LanceRealtimeTableDeclaration.identifies(selected, reference)) {
                throw new IllegalStateException("Merged event base differs from the selected table");
            }
            var closure = exact.acceptedExactClosure(reference).orElseThrow(
                    () -> new IllegalStateException("Merged event base lacks its accepted object closure"));
            closure.requireLegacy();
            if (closure.dataObjects() != 1 || !closure.publication().equals(SourceRetentionIdentity.from(reference))) {
                throw new IllegalStateException("Merged event base requires its exact single DATA object");
            }
            var manifest = closure.manifest();
            if (!manifest.uri().equals(reference.datasetUri() + "/" + reference.manifestRelativePath())
                    || manifest.revision().sizeBytes() != reference.manifestSize()
                    || !manifest.sha256().equals(LanceTableHandle.hex(reference.manifestSha256()))) {
                throw new IllegalStateException("Merged event manifest differs from the accepted publication");
            }
            manifest.toMembershipReceipt(new CatalogObjectMembership.Scope(
                    reference.exactRevisionScopeSha256(), reference.datasetUri()));
            return reference;
        });
    }

    Optional<AcceptedSourceSnapshot> currentRealtimeMergedBase(LanceTableHandle selected) {
        return reopenRealtimeMergedBase(selected).filter(ignored ->
                selected.equals(load(selected.catalog(), selected.tenantId(), selected.table())));
    }

    Snapshot loadRealtimeInitializationSource(LanceTableHandle selector, String executionId, String principal,
            byte[] authorizationScope) {
        requireCatalog(selector.catalog());
        if (!(authority instanceof LanceSourceDefinitions.RealtimeInitialization event)) {
            throw new UnsupportedOperationException("Original realtime initialization owner is not installed");
        }
        var snapshot = event.reopenRealtimeInitializationSource(state(selector), executionId, principal,
                authorizationScope);
        return new Snapshot(decode(snapshot.table()), snapshot.reference());
    }

    LanceSourceDefinitions.AppendBase ordinaryAppendBase(LanceTableHandle base) {
        requireCatalog(base.catalog());
        if (!(authority instanceof LanceSourceDefinitions.OrdinaryAppend ordinary)) {
            throw new UnsupportedOperationException("Original ordinary APPEND requires its catalog authority");
        }
        return ordinary.reopenOrdinaryAppendBase(state(base));
    }

    Optional<SourceSchemaEvolutionIntent> reopenSchemaEvolutionIntent(String executionId, Snapshot snapshot) {
        requireCatalog(snapshot.table().catalog());
        return authority.reopenSchemaEvolutionIntent(executionId,
                new SourceSnapshot(state(snapshot.table()), snapshot.reference()));
    }

    void recordSchemaEvolutionIntent(SourceSchemaEvolutionIntent intent) {
        requireCatalog(intent.base().reference().deployment().catalog());
        authority.recordSchemaEvolutionIntent(intent);
    }

    Optional<Snapshot> accepted(
            LanceOutputHandle output, List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        requireCatalog(output.table().catalog());
        return authority.accepted(state(output.table()), fragments, context)
                .map(snapshot -> new Snapshot(decode(snapshot.table()), snapshot.reference()));
    }
    SourcePublicationReservation reserve(LanceOutputHandle output, List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        requireCatalog(output.table().catalog());
        return authority.reserve(state(output.table()), fragments, context);
    }
    Snapshot accept(LanceOutputHandle output, SourcePublicationReservation reservation,
            PreparedSourcePublication publication, long insertedRows) {
        var base = output.table();
        var operation = output.allocation().operation();
        long expectedRows = operation == org.pangrova.connector.api.enums.NativeWriteOperation.APPEND
                || operation.updatesStableRows() ? Math.addExact(base.rowCount(), insertedRows) : insertedRows;
        if (publication.rows() != expectedRows) {
            throw new IllegalArgumentException("SDK manifest rows differ from winners");
        }
        var next = new LanceTableHandle(
                base.catalog(), base.tenantId(), base.table(), base.tableId(), base.datasetUri(),
                base.columns(), base.properties(), base.schemaFence(), Math.addExact(base.version(), 1),
                Math.addExact(base.revision(), 1), expectedRows);
        var accepted = authority.accept(reservation, publication, state(next));
        return new Snapshot(decode(accepted.table()), accepted.reference());
    }
    org.pangrova.connector.api.metadata.DistributedWriteAbortReceipt abort(
            LanceOutputHandle output, DistributedWriteCommitContext context) {
        requireCatalog(output.table().catalog());
        return authority.abort(reservation(output, context));
    }

    SourcePublicationReservation reservation(LanceOutputHandle output, DistributedWriteCommitContext context) {
        requireCatalog(output.table().catalog());
        return new SourcePublicationReservation(
                state(output.table()), context.executionId(), context.commitFingerprint(),
                "_pangrova/prepared/" + context.commitFingerprint() + ".manifest",
                output.acceptedWriteBaseSnapshot());
    }

    record Snapshot(LanceTableHandle table, AcceptedSourceSnapshot reference) {
        Snapshot {
            java.util.Objects.requireNonNull(table);
            java.util.Objects.requireNonNull(reference);
        }

        byte[] manifestDigest() { return reference.manifestSha256(); }
    }

    private void requireCatalog(String catalog) {
        if (!authority.deployment().catalog().equals(catalog)) throw new SecurityException("Source catalog differs");
    }
    static void requireSchema(String schema) {
        if (schema == null || schema.isBlank()) throw new IllegalArgumentException("Schema name must not be blank");
    }
    static SourceTableState state(LanceTableHandle table) {
        try {
            return new SourceTableState(
                    new SourceTableKey(table.tenantId(), table.table()),
                    table.tableId(), table.datasetUri(), 1, table.revision(), table.version(), table.rowCount(),
                    table.schemaFence(), LanceOutputHandleCodec.MAPPER.writeValueAsBytes(table));
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot encode source table", failure);
        }
    }
    static LanceTableHandle decode(SourceTableState state) {
        try {
            var table = LanceOutputHandleCodec.MAPPER.readValue(state.payload(), LanceTableHandle.class);
            if (!table.tenantId().equals(state.key().tenant()) || !table.table().equals(state.key().table())
                    || !table.tableId().equals(state.tableId()) || !table.datasetUri().equals(state.datasetUri())
                    || state.generation() != 1 || table.version() != state.version()
                    || table.revision() != state.revision()
                    || table.rowCount() != state.rows()
                    || !java.util.Arrays.equals(table.schemaFence(), state.schemaSha256())
                    || !java.util.Arrays.equals(state(table).payload(), state.payload())) {
                throw new IllegalStateException("Format metadata differs from authoritative source scalars");
            }
            return table;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Malformed source table", failure);
        }
    }
}
