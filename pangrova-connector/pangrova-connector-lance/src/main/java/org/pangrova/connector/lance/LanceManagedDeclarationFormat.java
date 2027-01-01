package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;

import java.util.Optional;
import java.util.function.Function;

/** Decode the original document using the same format invariants as native table reads. */
public final class LanceManagedDeclarationFormat implements LanceDeclarationFormat {
    @Override
    public ConnectorTableMetadata describe(org.pangrova.connector.api.metadata.table.SchemaTableName name,
            byte[] columns) {
        try {
            var declared = java.util.List.of(LanceOutputHandleCodec.MAPPER.readValue(columns, LanceColumn[].class));
            var names = declared.stream().map(LanceColumn::name).toList();
            if (declared.isEmpty() || java.util.Set.copyOf(names).size() != names.size()) {
                throw new IllegalArgumentException("Invalid managed Lance column projection");
            }
            var metadata = declared.stream().map(column -> {
                var field = column.metadata();
                if (!column.equals(LanceColumn.from(field))) {
                    throw new IllegalArgumentException("Inconsistent managed Lance column type");
                }
                return field;
            }).toList();
            return new ConnectorTableMetadata(name, names, metadata, java.util.Map.of());
        } catch (java.io.IOException malformed) {
            throw new IllegalArgumentException("Invalid managed Lance column projection", malformed);
        }
    }

    @Override
    public SourceTableState declare(String catalog, String tenant, String physicalId, String uri,
            ConnectorTableMetadata table, Function<NativeDatasetSchemaProfile, byte[]> fingerprint) {
        LanceMetadata.requireManagedDeclaration(table);
        var columns = LanceMetadata.createColumns(table);
        var profile = LanceOutputHandle.schemaProfile(uri, table.properties(), columns);
        if (profile != NativeDatasetSchemaProfile.STANDARD && profile != NativeDatasetSchemaProfile.ORDINARY_VECTOR) {
            throw new IllegalArgumentException("Expected an ordinary managed Lance table");
        }
        return LanceCatalogStore.state(new LanceTableHandle(catalog, tenant, table.table(), physicalId,
                uri, columns, table.properties(), fingerprint.apply(profile), 0, 1, 0));
    }

    @Override
    public SourceTableState declareForPublication(String catalog, String tenant, String physicalId, String uri,
            ConnectorTableMetadata table, Function<NativeDatasetSchemaProfile, byte[]> ordinary,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> blob) {
        if (LanceRealtimeTableDeclaration.declared(table.properties())) {
            LanceMetadata.requireManagedDeclaration(table);
            var columns = LanceMetadata.createColumns(table);
            var profile = LanceRealtimeTableDeclaration.profile(table.properties(), columns);
            if (!"event_id".equals(table.properties().get("primary-key")) || !uri.startsWith("s3://")
                    || !uri.endsWith("/" + physicalId + ".lance")) {
                throw new IllegalArgumentException("Realtime publication requires a managed S3 event table");
            }
            return LanceCatalogStore.state(new LanceTableHandle(catalog, tenant, table.table(), physicalId,
                    uri, columns, table.properties(), ordinary.apply(profile), 0, 1, 0));
        }
        if (!LanceManagedBlobDeclaration.declared(table.properties())) {
            return declare(catalog, tenant, physicalId, uri, table, ordinary);
        }
        LanceMetadata.requireManagedLocation(table);
        if (LanceRealtimeTableDeclaration.declared(table.properties())
                || !uri.startsWith("s3://") && !uri.startsWith("oss://") || !uri.endsWith("/" + physicalId + ".lance")) {
            throw new IllegalArgumentException("Invalid managed Blob source declaration");
        }
        var columns = LanceMetadata.createColumns(table);
        var names = LanceManagedBlobDeclaration.qualifiedWriteColumns(table.properties(), columns);
        var observed = blob.apply(names);
        var empty = new LanceTableHandle(catalog, tenant, table.table(), physicalId, uri, columns,
                table.properties(), observed.physicalSchemaSha256(), 0, 1, 0);
        // Reopen and validate the official typed Arrow schema before committing the original definition.
        LanceManagedBlobDeclaration.requireLogicalSchema(empty, observed.arrowSchemaIpc(), table.columns());
        return LanceCatalogStore.state(empty);
    }

    @Override
    public ConnectorTableMetadata restore(String catalog, SourceTableState original) {
        return LanceReadSelection.declaration(initial(catalog, original));
    }

    @Override
    public boolean stableTakeEligible(String catalog, SourceTableState original, long selectedVersion) {
        return initial(catalog, original).stableTakeAt(selectedVersion);
    }

    @Override
    public org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeMergeTarget realtimeSuccessor(
            String catalog, SourceTableState declaration, AcceptedSourceSnapshot base, long rows) {
        if (!declaration.key().tenant().equals(base.tenant()) || !catalog.equals(base.deployment().catalog())) {
            throw new SecurityException("Event merge requires the original tenant and deployment");
        }
        var current = LanceCatalogStore.decode(project(catalog, declaration, 2, 0));
        return LanceMetadata.realtimeSuccessor(new LanceCatalogStore.Snapshot(current, base), base, rows);
    }

    @Override
    public SourceTableState project(String catalog, SourceTableState original, long version, long rows) {
        var base = initial(catalog, original);
        if (version < 0 || rows < 0 || version == 0 && rows != 0) {
            throw new IllegalArgumentException("Invalid ordinary Lance head");
        }
        return LanceCatalogStore.state(new LanceTableHandle(base.catalog(), base.tenantId(), base.table(),
                base.tableId(), base.datasetUri(), base.columns(), base.properties(), base.schemaFence(),
                version, Math.addExact(version, 1), rows));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection qualitySelection(String catalog,
            SourceTableState original, AcceptedSourceSnapshot snapshot, long rows,
            java.util.Map<String,Integer> fields, java.util.OptionalInt blobField) {
        var table = LanceCatalogStore.decode(project(catalog, original, snapshot.version(), rows));
        if (!snapshot.datasetUri().startsWith("s3://") || snapshot.exactRevisionScopeSha256().isEmpty()
                || !snapshot.datasetUri().equals(original.datasetUri()) || !snapshot.tableId().equals(original.tableId())
                || !snapshot.tenant().equals(original.key().tenant()) || snapshot.generation() != original.generation()
                || !snapshot.deployment().catalog().equals(catalog)
                || !java.util.Arrays.equals(snapshot.schemaSha256(), original.schemaSha256())
                || table.columns().size() != fields.size() || java.util.Set.copyOf(fields.values()).size() != fields.size()
                || LanceManagedBlobDeclaration.declared(table.properties()) != blobField.isPresent()) {
            throw new SecurityException("Different quality declaration or manifest fields");
        }
        var blob = blobField.isPresent()
                ? LanceManagedBlobDeclaration.qualifiedWriteColumns(table.properties(), table.columns()).get(0) : null;
        var columns = new java.util.ArrayList<ConnectorTableMetadata.Column>();
        for (var field : table.columns()) {
            var column = field.metadata();
            var id = fields.get(column.name());
            if (id == null || id < 0 || column.fieldId().isPresent() && column.fieldId().getAsInt() != id) {
                throw new SecurityException("Missing original quality field");
            }
            if (column.name().equals(blob)) {
                if (id != blobField.orElseThrow()) throw new SecurityException("Different original Blob field");
                continue;
            }
            switch (column.type()) {
                case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, VARCHAR, DATE, TIMESTAMP,
                        TIMESTAMP_TZ, DECIMAL -> columns.add(new ConnectorTableMetadata.Column(column.name(),
                                column.type(), java.util.OptionalInt.of(id), column.parameterizedType(), column.writeDefault()));
                default -> throw new SecurityException("Non-scalar quality projection");
            }
        }
        if (columns.isEmpty()) throw new SecurityException("No scalar quality columns");
        var shape = LanceReadSelection.declaration(table);
        var metadata = new ConnectorTableMetadata(shape.table(), columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                columns, blobField.isPresent() ? java.util.Map.of() : shape.properties(), shape.identity());
        var owner = LanceGeneratedSourceEvidence.physicalOwner(snapshot);
        var schema = new org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity(
                table.tableIdentity().orElseThrow(), "lance-physical-fields-v1:" + owner.identity(), columns,
                org.pangrova.connector.api.enums.FieldIdStability.SELECTED_SOURCE);
        var binding = LanceReadSelection.capture(new LanceSnapshotResolver.Selection(table, Optional.of(snapshot)));
        return new org.pangrova.connector.api.metadata.table.ConnectorReadSelection(table,
                new org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata(metadata,
                        org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT),
                binding.statistics(), binding.state(), binding.snapshotId(), binding.sourceIdentity(),
                Optional.of(schema), Optional.empty(), Optional.of(owner));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection originalBlobSelection(String catalog,SourceTableState head,
            AcceptedSourceSnapshot snapshot,String column,long stableRow) {
        var table=LanceCatalogStore.decode(head);
        if (!table.catalog().equals(catalog) || !catalog.equals(snapshot.deployment().catalog())
                || !head.key().tenant().equals(snapshot.tenant()) || !table.datasetUri().equals(snapshot.datasetUri())
                || !table.tableId().equals(snapshot.tableId()) || table.version()!=snapshot.version()
                || !java.util.Arrays.equals(table.schemaFence(),snapshot.schemaSha256()) || !table.supportsBlobWindow(column,stableRow)) {
            throw new SecurityException("Invalid exact managed Blob schema selection");
        }
        return new org.pangrova.connector.api.metadata.table.ConnectorReadSelection(table,
                new org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata(LanceReadSelection.declaration(table),
                        org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT),
                new org.pangrova.connector.api.metadata.table.TableStatistics(table.rowCount(),-1),
                org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT,java.util.OptionalLong.of(table.version()),
                "lance-v1:"+snapshot.membershipId()+":"+java.util.HexFormat.of().formatHex(snapshot.manifestSha256()),
                Optional.empty(),Optional.of(LanceReadSelection.version(table)),Optional.empty());
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection originalFileSelection(
            String catalog, SourceTableState head, AcceptedSourceSnapshot snapshot, String field) {
        var table = LanceCatalogStore.decode(head);
        if (!catalog.equals(table.catalog()) || !catalog.equals(snapshot.deployment().catalog())
                || !head.key().tenant().equals(snapshot.tenant()) || !head.datasetUri().equals(snapshot.datasetUri())
                || !head.tableId().equals(snapshot.tableId()) || head.generation() != snapshot.generation()
                || head.version() != snapshot.version() || head.rows() <= 0
                || !java.util.Arrays.equals(head.schemaSha256(), snapshot.schemaSha256())
                || snapshot.exactRevisionScopeSha256().isEmpty() || !head.datasetUri().startsWith("s3://")
                || !"V2".equals(snapshot.namingScheme())) {
            throw new SecurityException("Changed original FILE declaration");
        }
        var selected = LanceReadSelection.capture(new LanceSnapshotResolver.Selection(table, Optional.of(snapshot)));
        if (selected.declaration().metadata().fileColumns().stream().noneMatch(column ->
                column.columnName().equals(field)
                        && column.storage() == org.pangrova.connector.api.enums.FileColumnStorageMode.MANAGED)) {
            throw new SecurityException("Expected the selected managed FILE column");
        }
        return selected;
    }

    @Override
    public ConnectorMetadata insert(String catalog, SourceTableState head, Optional<NameBinding> binding,
            Optional<AcceptedSourceSnapshot> parent,
            Optional<ExactObjectRevision> manifest, ConnectorSession session, Runnable revalidate) {
        var table = LanceCatalogStore.decode(head);
        if (!table.catalog().equals(catalog) || parent.isPresent() != manifest.isPresent()
                || parent.filter(snapshot -> !catalog.equals(snapshot.deployment().catalog())).isPresent()
                || (table.version() > 0) != parent.isPresent()) {
            throw new IllegalArgumentException("Missing original managed Lance parent");
        }
        if (binding.isPresent()) {
            var name = binding.orElseThrow();
            if (!name.originalTable().equals(table.table().table())
                    || !name.originalPayloadSha256().equals(org.pangrova.common.crypto.Sha256Digests.sha256Hex(head.payload()))
                    || !table.datasetUri().startsWith("s3://") || LanceManagedBlobDeclaration.declared(table.properties())) {
                throw new SecurityException("Renamed INSERT does not match the selected ordinary Lance parent");
            }
            revalidate.run();
            table = new LanceTableHandle(catalog, table.tenantId(),
                    new SchemaTableName(table.table().schema(), name.currentTable()), table.tableId(), table.datasetUri(),
                    table.columns(), table.properties(), table.schemaFence(), table.version(), table.revision(), table.rowCount());
        }
        return new LanceManagedInsert(table, session, parent, manifest, revalidate);
    }

    @Override
    public Optional<ConnectorMetadata> genesisInsert(String catalog, SourceTableState original, ConnectorSession session,
            Runnable requireCurrent, Runnable requireQualified,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> observation) {
        var table = LanceCatalogStore.decode(original);
        if (!LanceManagedBlobDeclaration.declared(table.properties())) return Optional.empty();
        return Optional.of(new LanceBlobGenesisSelection(initial(catalog, original), session, requireCurrent,
                requireQualified, observation));
    }

    @Override
    public ConnectorMetadata extentAppend(String catalog, SourceTableState head, AcceptedSourceSnapshot snapshot,
            ConnectorSession session, Runnable requireCurrent, Runnable requireQualified,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> observation) {
        var table=LanceCatalogStore.decode(head);
        if (!catalog.equals(table.catalog()) || !catalog.equals(snapshot.deployment().catalog())
                || !table.tableId().equals(snapshot.tableId()) || !table.datasetUri().equals(snapshot.datasetUri())
                || !table.tenantId().equals(snapshot.tenant()) || table.version()!=snapshot.version()
                || !java.util.Arrays.equals(table.schemaFence(),snapshot.schemaSha256())
                || !LanceManagedBlobDeclaration.declared(table.properties())) {
            throw new IllegalArgumentException("Expected original SQL-accepted Blob APPEND parent");
        }
        return new LanceBlobAppendSelection(table,session,snapshot,requireCurrent,requireQualified,observation);
    }

    @Override
    public ConnectorMetadata retention(String catalog, SourceTableState head, AcceptedSourceSnapshot snapshot,
            ConnectorSession session, org.pangrova.protocol.catalog.LanceBlobRetention.Controller controller,
            Runnable revalidate) {
        var table = LanceCatalogStore.decode(head);
        if (!table.catalog().equals(catalog) || !table.datasetUri().startsWith("s3://")
                || table.version() <= 0 || table.version() != snapshot.version()
                || !table.tableId().equals(snapshot.tableId()) || !table.datasetUri().equals(snapshot.datasetUri())
                || !LanceManagedBlobDeclaration.declared(table.properties())) {
            throw new IllegalArgumentException("Expiration requires the accepted managed S3 Blob declaration");
        }
        return new LanceRetentionSelection(table, session,
                new org.pangrova.connector.api.metadata.SourceSnapshot(head, snapshot), controller, revalidate);
    }

    private static LanceTableHandle initial(String catalog, SourceTableState original) {
        var table = LanceCatalogStore.decode(original);
        if (!table.catalog().equals(catalog) || table.version() != 0 || table.revision() != 1
                || table.rowCount() != 0) {
            throw new IllegalArgumentException("Lance declaration differs from the original empty table");
        }
        return table;
    }

    @Override
    public ConnectorMetadata events(org.pangrova.connector.api.metadata.table.SchemaTableName name,
            AcceptedSourceSnapshot base, long rows, String store, ConnectorSession session,
            org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl control, Runnable revalidate) {
        return new LanceEventWriter(name, base, rows, store, session, control, revalidate);
    }
}
