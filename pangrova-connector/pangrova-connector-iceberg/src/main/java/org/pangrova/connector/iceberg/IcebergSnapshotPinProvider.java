package org.pangrova.connector.iceberg;

import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.exception.SnapshotExpiredException;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.SnapshotRef;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Ordinary SDK tags and independent retained source holds use their respective publication authorities. */
final class IcebergSnapshotPinProvider implements SnapshotPinProvider {
    private final Catalog catalog;
    private final IcebergAcceptedReads reads;
    private final ConnectorSession retainedSession;
    private final boolean datasetSourceHolds;
    private final boolean scopedIndex;

    IcebergSnapshotPinProvider(Catalog catalog) {
        this(catalog, IcebergAcceptedReads.NONE, null);
    }

    IcebergSnapshotPinProvider(Catalog catalog, IcebergAcceptedReads reads, ConnectorSession retainedSession) {
        this(catalog, reads, retainedSession, false);
    }

    IcebergSnapshotPinProvider(Catalog catalog, IcebergAcceptedReads reads, ConnectorSession retainedSession,
            boolean datasetSourceHolds) {
        this(catalog, reads, retainedSession, datasetSourceHolds, false);
    }

    static IcebergSnapshotPinProvider forIndex(Catalog catalog, IcebergAcceptedReads reads, ConnectorSession session) {
        return new IcebergSnapshotPinProvider(catalog, reads, Objects.requireNonNull(session), false, true);
    }

    private IcebergSnapshotPinProvider(Catalog catalog, IcebergAcceptedReads reads, ConnectorSession retainedSession,
            boolean datasetSourceHolds, boolean scopedIndex) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.reads = Objects.requireNonNull(reads, "reads");
        this.retainedSession = datasetSourceHolds ? Objects.requireNonNull(retainedSession) : retainedSession;
        this.datasetSourceHolds = datasetSourceHolds;
        this.scopedIndex = scopedIndex;
    }

    private void requireIndexScope(String catalogName, String schemaName) {
        if (scopedIndex && (!retainedSession.getCatalog().equals(java.util.Optional.of(catalogName))
                || !retainedSession.getSchema().equals(java.util.Optional.of(schemaName)))) {
            throw new SecurityException("Iceberg index snapshot holds require the authenticated catalog/schema");
        }
    }

    private void requireOrdinary(String schema, String table) {
        var name = new SchemaTableName(schema, table);
        if (retainedSession != null) reads.requireOrdinaryMutation(retainedSession, name);
        reads.requireOrdinaryTable(name);
    }

    private void mutate(String schema, String table, Runnable action) {
        requireOrdinary(schema, table);
        reads.runOrdinaryMutation(new SchemaTableName(schema, table), action);
    }

    @Override
    public void pinSnapshot(String catalogName, String schemaName, String tableName,
                            String snapshotToken, SnapshotPinOwner owner) {
        requireIndexScope(catalogName, schemaName);
        mutate(schemaName, tableName, () -> pin(load(schemaName, tableName), snapshotToken, owner));
    }

    private static void pin(Table table, String snapshotToken, SnapshotPinOwner owner) {
        long snapshotId = snapshotId(snapshotToken);
        String tag = tag(owner, snapshotToken);
        if (exactTagExists(table, owner, snapshotToken, snapshotId)) {
            return;
        }
        if (table.snapshot(snapshotId) == null) {
            throw new SnapshotExpiredException(snapshotToken,
                    "Cannot pin expired Iceberg snapshot " + snapshotToken);
        }
        table.manageSnapshots().createTag(tag, snapshotId)
                .setMaxRefAgeMs(tag, Long.MAX_VALUE).commit();
    }

    @Override
    public void unpinSnapshot(String catalogName, String schemaName, String tableName,
                              String snapshotToken, SnapshotPinOwner owner) {
        requireIndexScope(catalogName, schemaName);
        mutate(schemaName, tableName, () -> unpin(load(schemaName, tableName), snapshotToken, owner));
    }

    private static void unpin(Table table, String snapshotToken, SnapshotPinOwner owner) {
        long snapshotId = snapshotId(snapshotToken);
        if (exactTagExists(table, owner, snapshotToken, snapshotId)) {
            table.manageSnapshots().removeTag(tag(owner, snapshotToken)).commit();
        }
    }

    @Override
    public void validateSnapshotPin(String catalogName, String schemaName, String tableName,
                                    String snapshotToken, SnapshotPinOwner owner) {
        if (accepted(catalogName, schemaName, tableName)) {
            if (!getSnapshotPinsForIndex(catalogName, schemaName, tableName, owner.indexId())
                    .contains(new SnapshotPinReference(snapshotToken, owner))) {
                throw new SnapshotExpiredException(snapshotToken, "No matching Iceberg scalar publication hold");
            }
            return;
        }
        Table table;
        try {
            table = load(schemaName, tableName);
        } catch (NoSuchTableException missing) {
            var expired = new SnapshotExpiredException(snapshotToken,
                    "Pinned Iceberg source table is no longer available: " + schemaName + "." + tableName);
            expired.initCause(missing);
            throw expired;
        }
        validate(table, snapshotToken, owner);
    }

    private static void validate(Table table, String snapshotToken, SnapshotPinOwner owner) {
        long snapshotId = snapshotId(snapshotToken);
        if (!exactTagExists(table, owner, snapshotToken, snapshotId)) {
            throw new SnapshotExpiredException(snapshotToken,
                    "Iceberg index snapshot pin is absent for " + owner.id());
        }
        if (table.snapshot(snapshotId) == null) {
            throw new SnapshotExpiredException(snapshotToken,
                    "Pinned Iceberg snapshot is no longer readable: " + snapshotToken);
        }
    }

    private boolean accepted(String catalogName, String schema, String table) {
        requireIndexScope(catalogName, schema);
        if (!reads.hasReceiptBackedPublication(new SchemaTableName(schema, table))) return false;
        if (retainedSession == null || !retainedSession.getCatalog().equals(java.util.Optional.of(catalogName))
                || !retainedSession.getSchema().equals(java.util.Optional.of(schema))) {
            throw new SecurityException("Iceberg scalar retention requires its authorized catalog and schema");
        }
        return true;
    }

    @Override
    public void pinScalarSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        if (accepted(catalogName, schema, table)) {
            reads.scalarHold(retainedSession, new SchemaTableName(schema, table), snapshotId(snapshot), owner,
                    physicalOwner, false);
            return;
        }
        mutate(schema, table, () -> pin(guardedPhysicalTable(schema, table, physicalOwner), snapshot, owner));
    }

    @Override
    public void unpinScalarSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        if (accepted(catalogName, schema, table)) {
            reads.scalarHold(retainedSession, new SchemaTableName(schema, table), snapshotId(snapshot), owner,
                    physicalOwner, true);
            return;
        }
        mutate(schema, table, () -> unpin(guardedPhysicalTable(schema, table, physicalOwner), snapshot, owner));
    }

    private Table guardedPhysicalTable(String schema, String name, PhysicalSourceOwner expected) {
        Objects.requireNonNull(expected, "physicalOwner");
        Table table = load(schema, name);
        if (!(table instanceof HasTableOperations operations)) {
            throw new IllegalStateException("Scalar snapshot retention requires authoritative Iceberg metadata");
        }
        var base = operations.operations().current();
        if (base == null || !Sha256Digests.equalSha256(expected.identity(), IcebergReadBinder.identity(base, null))) {
            throw new IllegalStateException("Scalar snapshot source incarnation changed");
        }
        return new BaseTable(new IcebergDeclarationTableOperations(operations.operations(), base, () -> {}),
                table.name());
    }

    @Override
    public void pinRetainedSnapshot(String catalogName, String schemaName, String tableName,
            String snapshotToken, SnapshotPinOwner owner, TableIdentity expected) {
        requireRetainedScope(catalogName, schemaName, owner, expected);
        if (!usesAcceptedOwner(owner) || !reads.retainSnapshotOwner(retainedSession,
                new SchemaTableName(schemaName, tableName),
                snapshotId(snapshotToken), expected, owner, false)) {
            mutate(schemaName, tableName,
                    () -> pin(guardedRetainedTable(schemaName, tableName, expected), snapshotToken, owner));
        }
    }

    @Override
    public void validateRetainedSnapshot(String catalogName, String schemaName, String tableName,
            String snapshotToken, SnapshotPinOwner owner, TableIdentity expected) {
        requireRetainedScope(catalogName, schemaName, owner, expected);
        if (!usesAcceptedOwner(owner) || !reads.retainSnapshotOwner(retainedSession,
                new SchemaTableName(schemaName, tableName),
                snapshotId(snapshotToken), expected, owner, true)) {
            requireOrdinary(schemaName, tableName);
            validate(guardedRetainedTable(schemaName, tableName, expected), snapshotToken, owner);
        }
    }

    @Override
    public void unpinRetainedSnapshot(String catalogName, String schemaName, String tableName,
            String snapshotToken, SnapshotPinOwner owner, TableIdentity expected) {
        requireRetainedScope(catalogName, schemaName, owner, expected);
        var retired = usesAcceptedOwner(owner) ? reads.retireSnapshotOwner(retainedSession,
                new SchemaTableName(schemaName, tableName),
                snapshotId(snapshotToken), expected, owner, false) : java.util.Optional.<Boolean>empty();
        if (retired.isPresent()) {
            if (!retired.orElseThrow()) {
                throw new IllegalStateException("Iceberg retained source owner retirement is unconfirmed");
            }
            return;
        }
        mutate(schemaName, tableName,
                () -> unpin(guardedRetainedTable(schemaName, tableName, expected), snapshotToken, owner));
    }

    @Override
    public boolean revokeUnconfirmedRetainedSnapshot(String catalogName, String schemaName, String tableName,
            String snapshotToken, SnapshotPinOwner owner, TableIdentity expected) {
        requireRetainedScope(catalogName, schemaName, owner, expected);
        return usesAcceptedOwner(owner) && reads.retireSnapshotOwner(retainedSession,
                new SchemaTableName(schemaName, tableName),
                snapshotId(snapshotToken), expected, owner, true).orElse(false);
    }

    /** A scoped owner resolves accepted snapshot receipts before considering SDK tags. */
    private boolean usesAcceptedOwner(SnapshotPinOwner owner) {
        return datasetSourceHolds || owner.isGeneratedValueGeneration();
    }

    private void requireRetainedScope(String catalogName, String schemaName, SnapshotPinOwner owner,
            TableIdentity expected) {
        owner.requireRetainedSourceOwner();
        if (!"ICEBERG".equals(expected.format()) || !expected.hasFormatUuid()
                || (usesAcceptedOwner(owner)
                    && (retainedSession == null
                        || !retainedSession.getCatalog().equals(java.util.Optional.of(catalogName))
                        || !retainedSession.getSchema().equals(java.util.Optional.of(schemaName))))) {
            throw new IllegalArgumentException(
                    "Incarnation-bound snapshot retention requires an exact retained source owner");
        }
    }

    private Table guardedRetainedTable(String schema, String name, TableIdentity expected) {
        Table table = load(schema, name);
        if (!(table instanceof HasTableOperations operations)) {
            throw new IllegalStateException("Retained snapshot requires authoritative Iceberg metadata");
        }
        var base = operations.operations().current();
        if (base == null || !expected.formatTableUuid().equals(base.uuid())
                || !expected.location().equals(base.location())) {
            throw new IllegalStateException("Retained snapshot source incarnation changed");
        }
        // The CAS guard rejects any SDK refresh against a different metadata base. A benign concurrent
        // append may cause a retry at the durable retained-source intent; a replacement can never inherit
        // this pin mutation.
        return new BaseTable(new IcebergDeclarationTableOperations(operations.operations(), base, () -> {}),
                table.name());
    }

    @Override
    public List<String> getPinnedSnapshots(String catalogName, String schemaName, String tableName) {
        if (accepted(catalogName, schemaName, tableName)) {
            return reads.scalarPins(retainedSession, new SchemaTableName(schemaName, tableName),
                    java.util.Optional.empty()).stream().map(SnapshotPinReference::snapshotToken).distinct().toList();
        }
        return checkedSnapshotTokens(load(schemaName, tableName)).stream().distinct().toList();
    }

    @Override
    public List<SnapshotPinReference> getSnapshotPinsForIndex(
            String catalogName, String schemaName, String tableName, String indexId) {
        if (accepted(catalogName, schemaName, tableName)) {
            return reads.scalarPins(retainedSession, new SchemaTableName(schemaName, tableName),
                    java.util.Optional.of(indexId));
        }
        Table table = load(schemaName, tableName);
        List<SnapshotPinReference> result = new ArrayList<>();
        String prefix = SnapshotPinTags.indexPrefix(indexId);
        for (var entry : table.refs().entrySet()) {
            String tag = entry.getKey();
            if (!tag.startsWith(prefix)) {
                continue;
            }
            SnapshotPinTags.DecodedSnapshotPin decoded = SnapshotPinTags.decode(tag, indexId);
            if (decoded != null) {
                requireExactTag(entry.getValue(), snapshotId(decoded.snapshotToken()), tag);
                result.add(new SnapshotPinReference(decoded.snapshotToken(),
                        new SnapshotPinOwner(indexId, decoded.generation(), decoded.attemptId())));
                continue;
            }
            if (entry.getValue().isTag()) {
                throw new IllegalStateException("Unqualified snapshot pin tag requires reconciliation: " + indexId);
            }
        }
        return result.stream().distinct().toList();
    }

    /** Unknown owner names confer no release authority and must survive SDK expiration too. */
    static void requirePermanentOwners(Table table) {
        checkedSnapshotTokens(table);
        table.refs().forEach((name, reference) -> {
            SnapshotPinTags.requireMaterializationTarget(name, reference.snapshotId());
            if (SnapshotPinTags.reservedReference(name)
                    && (!reference.isTag() || !Long.valueOf(Long.MAX_VALUE).equals(reference.maxRefAgeMs()))) {
                throw new IllegalStateException("Protected Iceberg reference lacks independent retention");
            }
        });
    }

    /** Check the exact expiration base before the SDK can discard any owner reference. */
    static List<String> checkedSnapshotTokens(Table table) {
        List<String> result = new ArrayList<>();
        for (var entry : table.refs().entrySet()) {
            String tag = entry.getKey();
            if (!tag.startsWith(SnapshotPinTags.PREFIX)) {
                continue;
            }
            SnapshotPinTags.DecodedSnapshotPin decoded = SnapshotPinTags.decodeAny(tag);
            if (decoded != null) {
                requireExactTag(entry.getValue(), snapshotId(decoded.snapshotToken()), tag);
                result.add(decoded.snapshotToken());
                continue;
            }
            // Unknown tags have no owner evidence, but their actual SDK snapshot
            // reference remains retained. Never infer a token from the tag name.
            if (entry.getValue().isTag()) {
                result.add(Long.toString(entry.getValue().snapshotId()));
            }
        }
        return List.copyOf(result);
    }

    private Table load(String schemaName, String tableName) {
        reads.requireOrdinaryTable(new SchemaTableName(schemaName, tableName));
        Table table = catalog.loadTable(TableIdentifier.of(schemaName, tableName));
        table.refresh();
        return table;
    }

    private static boolean exactTagExists(Table table, SnapshotPinOwner owner, String token, long snapshotId) {
        String name = tag(owner, token);
        SnapshotRef ref = table.refs().get(name);
        if (ref == null) {
            return false;
        }
        requireExactTag(ref, snapshotId, name);
        return true;
    }

    private static String tag(SnapshotPinOwner owner, String snapshotToken) {
        return SnapshotPinTags.forSnapshot(owner.indexId(), owner.generation(), owner.attemptId(), snapshotToken);
    }

    private static long snapshotId(String snapshotToken) {
        try {
            long id = Long.parseLong(snapshotToken);
            if (id <= 0 || !Long.toString(id).equals(snapshotToken)) {
                throw new NumberFormatException("non-canonical Iceberg snapshot");
            }
            return id;
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Invalid Iceberg snapshot token", invalid);
        }
    }

    private static void requireExactTag(SnapshotRef ref, long snapshotId, String tag) {
        if (!ref.isTag() || ref.snapshotId() != snapshotId) {
            throw new IllegalStateException("Iceberg index pin " + tag + " differs from its snapshot");
        }
        if (!Long.valueOf(Long.MAX_VALUE).equals(ref.maxRefAgeMs())) {
            throw new IllegalStateException("Iceberg index pin " + tag + " lacks independent retention");
        }
    }
}
