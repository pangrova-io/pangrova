package org.pangrova.connector.paimon;

import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.connector.paimon.write.PaimonNativePhysicalWriteProvider;
import org.pangrova.connector.paimon.write.PaimonObservedWriteStaging;
import org.pangrova.connector.paimon.write.PaimonOrdinaryBucketWriteLayout;
import org.pangrova.connector.paimon.write.PaimonPhysicalWriteAllocations;
import org.pangrova.protocol.catalog.PhysicalFileWriteReceipts;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Exact output allocation and sole durable SDK publication; no execution of row data. */
final class PaimonWriteLifecycle {
    private final Catalog catalog;
    private final String catalogName;
    private final PaimonCommitNotifier notifier;
    private final PaimonNativePhysicalWriteProvider physical;

    PaimonWriteLifecycle(Catalog catalog, String catalogName, PaimonCommitNotifier notifier) {
        this.catalog = catalog;
        this.catalogName = catalogName;
        this.notifier = notifier;
        this.physical = new PaimonNativePhysicalWriteProvider(catalog, catalogName);
    }

    PaimonNativePhysicalWriteProvider physical() { return physical; }

    boolean reclaimObservedStaging(ConnectorSession session, PaimonOutputTableHandle verifiedOutput,
            List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        // Retained SDK outputs belong to their exact issuance journal, including every fixed bucket slot.
        // Neither they nor physical files can be reclaimed using ordinary SDK staging names.
        if (verifiedOutput.authoritativeAppend().isPresent()
                || verifiedOutput.nativePhysicalWriteAllocation().isPresent()) return false;
        if (!tenantId(session).equals(context.tenantId()) || context.copyFile() != null) {
            throw new IllegalArgumentException("Paimon cleanup context differs from the bound tenant");
        }
        try {
            return PaimonObservedWriteStaging.reclaim(verifiedOutput, fragments);
        } catch (IOException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Observed Paimon staged objects could not be reclaimed", e);
        }
    }

    PaimonOutputTableHandle create(org.pangrova.connector.api.metadata.table.ConnectorTableMetadata metadata) {
        if (metadata.typedColumns().stream().anyMatch(column -> column.writeDefault().isPresent())) {
            // Paimon 2.1.1 substitutes its default for explicit NULL at write time.
            // Until that differs from omission, do not silently claim SQL DEFAULT semantics.
            throw new UnsupportedOperationException("Paimon CREATE column DEFAULT is not supported");
        }
        PaimonTableHandleFactory.requireWriteDeclarationSupported(metadata.properties());
        var schema = org.pangrova.connector.paimon.schema.PaimonSchemaBuilder.buildPaimonSchema(metadata);
        var id = PaimonTableIdentity.physicalIdentifier(catalog, metadata.table().schema(), metadata.table().table());
        try {
            catalog.createTable(id, schema, false);
            return PaimonTableHandleFactory.outputFromTable(
                    metadata.table().schema(), metadata.table().table(), PaimonTableIdentity.loadFresh(catalog, id));
        } catch (Catalog.TableAlreadyExistException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_ALREADY_EXISTS,
                    "Table already exists: " + id, failure);
        } catch (Catalog.DatabaseNotExistException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SCHEMA_NOT_FOUND,
                    "Database not found: " + id.getDatabaseName(), failure);
        } catch (Catalog.TableNotExistException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Failed to load created table: " + id, failure);
        }
    }

    void deleteByFilter(PaimonTableHandle handle, org.pangrova.connector.api.metadata.DeleteFilter filter) {
        PaimonDeleteByFilterExecutor.execute(load(handle.schemaName(), handle.tableName()),
                filter, handle.schemaName(), handle.tableName());
    }

    PaimonOutputTableHandle insert(PaimonTableHandle handle) {
        Table table = ordinaryWriteTarget(handle);
        PaimonDdlOperations.warnCrossPartitionUpdateIfNeeded(table, handle);
        var output = PaimonTableHandleFactory.outputFromTable(handle.schemaName(), handle.tableName(), table, "INSERT");
        if (table instanceof FileStoreTable fileStore
                && "lance".equalsIgnoreCase(fileStore.options().get("file.format"))) {
            return output.withPhysicalAllocation(
                    PaimonPhysicalWriteAllocations.append(fileStore, output.baseSnapshotId()));
        }
        return output;
    }

    PaimonOutputTableHandle merge(PaimonTableHandle handle) {
        Table table = ordinaryWriteTarget(handle);
        if (table.primaryKeys().isEmpty()) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "CDC MERGE requires a primary key table: "
                            + handle.schemaName() + "." + handle.tableName());
        }
        return PaimonTableHandleFactory.outputFromTable(
                handle.schemaName(), handle.tableName(), table, "MERGE");
    }

    PaimonOutputTableHandle overwrite(PaimonTableHandle handle) {
        return PaimonTableHandleFactory.outputFromTable(handle.schemaName(), handle.tableName(),
                ordinaryWriteTarget(handle), "OVERWRITE");
    }

    PaimonOutputTableHandle overwrite(PaimonTableHandle handle, Map<String, String> partition) {
        return PaimonTableHandleFactory.outputFromTable(handle.schemaName(), handle.tableName(),
                ordinaryWriteTarget(handle), partition);
    }

    PaimonOutputTableHandle delete(PaimonTableHandle handle) {
        Table table = ordinaryWriteTarget(handle);
        if (table.primaryKeys().isEmpty()) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "DELETE requires a primary key table: " + handle.schemaName() + "." + handle.tableName());
        }
        return PaimonTableHandleFactory.outputFromTable(handle.schemaName(), handle.tableName(), table, "DELETE");
    }

    private Table ordinaryWriteTarget(PaimonTableHandle handle) {
        Table table = load(handle.schemaName(), handle.tableName());
        PaimonOrdinaryBucketWriteLayout.require(table);
        return table;
    }

    CommittedWrite finish(ConnectorSession session, PaimonOutputTableHandle handle, List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        return finishWithPublication(session, handle, fragments, context).committed();
    }

    record Finished(CommittedWrite committed, Optional<Snapshot> publication) {}

    Finished finishWithPublication(ConnectorSession session, PaimonOutputTableHandle handle,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        byte[] bindingBytes = context.writeOutputBinding();
        WriteOutputBinding binding = parseWriteBinding(bindingBytes);
        PaimonOutputTableHandle journaled = boundHandle(binding);
        if (handle.authoritativeAppend().isPresent() || journaled.authoritativeAppend().isPresent()) {
            throw new IllegalStateException("Retained Paimon APPEND must be published by its original catalog owner");
        }
        requireSameTarget(handle, journaled);
        String tenant = tenantId(session);
        validateFingerprint(tenant, journaled, fragments, context, bindingBytes);
        var identifier = PaimonTableIdentity.physicalIdentifier(catalog, journaled.schemaName(), journaled.tableName());
        Table table;
        try {
            table = PaimonTableIdentity.loadFresh(catalog, identifier);
        } catch (Catalog.TableNotExistException failure) {
            throw new org.pangrova.connector.api.exception.SourceTableUnavailableException(
                    "Paimon publication target is absent: " + identifier, failure);
        }
        var exactTable = PaimonTableIdentity.requireSame(
                table, journaled.tableUuid(), journaled.tableLocation(), journaled.schemaFingerprint(),
                "Paimon distributed write");
        Supplier<Optional<Snapshot>> existingPublication =
                () -> exactTable.snapshotManager().latestSnapshotOfUser(context.commitFingerprint());
        PaimonDistributedWriteFinisher.DeserializedFragments prepared;
        var allocation = journaled.nativePhysicalWriteAllocation();
        if (allocation.isEmpty() && !PaimonOrdinaryBucketWriteLayout.supports(exactTable.bucketMode())
                && existingPublication.get().isEmpty()) {
            PaimonOrdinaryBucketWriteLayout.require(exactTable);
        }
        if (allocation.isPresent()) {
            if (!binding.hasPhysical()) {
                throw new IllegalArgumentException("Durable physical output binding is missing");
            }
            var receipts = PhysicalFileWriteReceipts.decode(binding.getPhysical(), fragments);
            var snapshot = existingPublication.get();
            var messages = physical.prepareCommitMessages(session, journaled, allocation.orElseThrow(), exactTable,
                    binding, receipts, context, snapshot.isPresent());
            prepared = new PaimonDistributedWriteFinisher.DeserializedFragments(messages, CommitEventType.APPEND);
            existingPublication = () -> snapshot;
        } else {
            prepared = PaimonDistributedWriteFinisher.deserialize(fragments, journaled);
            if (context.cdcSource() != null && journaled.requiresSingleCdcRange()) {
                var snapshot = existingPublication.get();
                if (snapshot.isEmpty() && (context.cdcSource().ranges().size() != 1 || fragments.size() != 1)) {
                    throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                            "Paimon CDC MERGE requires one ordered source range and SDK fragment");
                }
                existingPublication = () -> snapshot;
            }
        }
        var published = PaimonDistributedWriteFinisher.finishWithSnapshot(exactTable, journaled, prepared, context,
                existingPublication,
                (schema, target, added, removed, snapshot, event, fingerprint) -> notifier.notify(
                        tenant, schema, target, added, removed, snapshot, event, fingerprint));
        return new Finished(published.committed(), published.snapshot());
    }

    /**
     * The journaled output binding is the authoritative write identity for a first attempt and
     * crash recovery. Reconstructed handles may only restate the same target.
     */
    static PaimonOutputTableHandle boundHandle(WriteOutputBinding binding) {
        var serialized = binding.hasPhysical()
                ? binding.getPhysical().getOutputHandle()
                : binding.hasConnector() ? binding.getConnector().getOutputHandle() : null;
        if (serialized == null) {
            throw new IllegalArgumentException("Durable Paimon write binding has no output handle");
        }
        var codec = new org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec();
        if (!codec.typeUrl().equals(serialized.getTypeUrl())
                || codec.codecVersion() != serialized.getCodecVersion()) {
            throw new IllegalArgumentException("Durable Paimon write binding uses an unsupported output handle");
        }
        return (PaimonOutputTableHandle) codec.deserialize(
                serialized.getCodecVersion(), serialized.getPayload().toByteArray());
    }

    private static void requireSameTarget(PaimonOutputTableHandle handle, PaimonOutputTableHandle journaled) {
        if (!handle.schemaName().equals(journaled.schemaName())
                || !handle.tableName().equals(journaled.tableName())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Recovered Paimon output handle differs from the journaled target");
        }
    }

    private void validateFingerprint(String tenant, PaimonOutputTableHandle handle,
            List<byte[]> fragments, DistributedWriteCommitContext context, byte[] bindingBytes) {
        if (context.copyFile() != null) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Paimon cannot publish an Iceberg COPY file claim marker");
        }
        if (handle.baseSnapshotId() != context.baseSnapshotId() || !tenant.equals(context.tenantId())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Paimon commit context does not match the bound write handle");
        }
        String expected = org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.compute(
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(context.executionId(),
                        context.tenantId(), catalogName,
                        new SchemaTableName(handle.schemaName(), handle.tableName()).toString(),
                        handle.writeMode(), handle.baseSnapshotId(), bindingBytes,
                        context.principal(), context.authorizationReceipt(), null, context.cdcSource()), fragments);
        if (!expected.equals(context.commitFingerprint())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Paimon write payload does not match durable commit fingerprint");
        }
    }

    static WriteOutputBinding parseWriteBinding(byte[] binding) {
        try {
            return WriteOutputBinding.parseFrom(binding);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed durable Paimon output binding", failure);
        }
    }

    private static String tenantId(ConnectorSession session) {
        java.util.Objects.requireNonNull(session, "session must not be null");
        String tenant = session.getProperties().get("tenant_id");
        if (tenant == null || tenant.isBlank()) {
            throw new IllegalArgumentException("tenant_id connector session property is required");
        }
        return tenant;
    }

    private Table load(String schema, String table) {
        var id = PaimonTableIdentity.physicalIdentifier(catalog, schema, table);
        try {
            return PaimonTableIdentity.loadFresh(catalog, id);
        } catch (Catalog.TableNotExistException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found: " + id, failure);
        }
    }
}
