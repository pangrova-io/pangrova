package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.SqlNumericLiterals;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.enums.RetainedReadContract;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.RetainedReadRelease;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import static org.pangrova.common.validation.Preconditions.requireText;
import static org.pangrova.connector.iceberg.IcebergMaterializationPins.requireExact;
import static org.pangrova.connector.iceberg.IcebergMaterializationPins.tagName;

/**
 * Iceberg materialization source contract.
 *
 * <p>Snapshots are held by an attempt-scoped Iceberg tag, so two attempts that
 * observe the same snapshot keep independent holds. The provider proves
 * append-only change intervals by walking the parent chain; any non-append
 * operation or delete manifest makes the interval unprovable, and the provider
 * fails closed instead of guessing. Partitioned tables additionally support
 * partition replacement when every partition field is an identity transform:
 * the provider names the partitions with added or removed data or delete files.</p>
 */
public final class IcebergMaterializationSourceProvider implements SourceProvider {

    private static final String CONNECTOR_ID = "iceberg";
    private static final String STRATEGY_VERSION = "iceberg-append-v2";

    private final Catalog catalog;
    private final String catalogName;
    private final IcebergAcceptedReads reads;

    /**
     * Creates the provider over a resolved Iceberg catalog.
     *
     * @param catalogName logical catalog name reported in source references
     * @param catalog Iceberg catalog used for snapshots and manifests
     */
    public IcebergMaterializationSourceProvider(String catalogName, Catalog catalog) {
        this(catalogName, catalog, IcebergAcceptedReads.NONE);
    }

    IcebergMaterializationSourceProvider(String catalogName, Catalog catalog, IcebergAcceptedReads reads) {
        if (catalogName == null || catalogName.isBlank()) {
            throw new IllegalArgumentException("catalogName must not be blank");
        }
        this.catalogName = catalogName;
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.reads = Objects.requireNonNull(reads, "reads");
    }

    @Override
    public String connectorId() {
        return CONNECTOR_ID;
    }

    @Override
    public MaterializationCapabilities capabilities(SourceRef source) {
        requireSource(source);
        if (reads.hasReceiptBackedPublication(tableName(source))) {
            return new MaterializationCapabilities(MaterializationCapabilities.CURRENT_VERSION,
                    false, false, false, false, false, false, false, false);
        }
        return new MaterializationCapabilities(
                MaterializationCapabilities.CURRENT_VERSION,
                true,
                true,
                true,
                partitionReplaceSupported(load(source)),
                false,
                false,
                true,
                true);
    }

    @Override
    public java.util.List<String> partitionColumns(SourceRef source) {
        requireSource(source);
        Table table = load(source);
        if (!partitionReplaceSupported(table)) {
            return java.util.List.of();
        }
        java.util.List<String> columns = new ArrayList<>(table.spec().fields().size());
        for (PartitionField field : table.spec().fields()) {
            String column = table.schema().findColumnName(field.sourceId());
            if (column == null) {
                return java.util.List.of();
            }
            columns.add(column);
        }
        return java.util.List.copyOf(columns);
    }

    @Override
    public SourceSnapshotRef describe(SourceRef source, String tenant, String snapshotToken,
            String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(snapshotToken, "snapshotToken");
        requireText(policyFingerprint, "policyFingerprint");
        Table table = load(source);
        long snapshotId = IcebergMaterializationSnapshotIdentity.exact(snapshotToken)
                ? IcebergMaterializationSnapshotIdentity.requireToken(table, snapshotToken)
                : parseSnapshotToken(snapshotToken, source);
        if (table.snapshot(snapshotId) == null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Iceberg snapshot " + snapshotId + " of " + source.canonicalName()
                            + " is not available");
        }
        String token = IcebergMaterializationSnapshotIdentity.exact(snapshotToken)
                ? snapshotToken : Long.toString(snapshotId);
        return new SourceSnapshotRef(CONNECTOR_ID, token,
                schemaFingerprint(table), policyFingerprint, Instant.now(), true);
    }

    @Override
    public SourceSnapshotRef describeEmpty(SourceRef source, String tenant, String sourceIdentity,
            String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(sourceIdentity, "sourceIdentity");
        requireText(policyFingerprint, "policyFingerprint");
        Table table = load(source);
        if (table.currentSnapshot() != null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg source " + source.canonicalName()
                            + " gained a data snapshot since planning");
        }
        String identity = emptyIdentity(table);
        if (!identity.equals(sourceIdentity)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg empty identity of " + source.canonicalName()
                            + " changed since planning");
        }
        return new SourceSnapshotRef(CONNECTOR_ID,
                SourceSnapshotRef.EMPTY_TOKEN_PREFIX + identity,
                schemaFingerprint(table), policyFingerprint, Instant.now(), true);
    }

    @Override
    public PinnedSource pin(SourceRef source, String tenant, SourceSnapshotRef expected,
            String pinOwner) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(pinOwner, "pinOwner");
        requireExpected(source, expected);
        return reads.runOrdinaryMutation(tableName(source), () -> pinOrdinary(source, tenant, expected, pinOwner));
    }

    private PinnedSource pinOrdinary(SourceRef source, String tenant, SourceSnapshotRef expected, String pinOwner) {
        Table table = load(source);
        if (expected.isEmptySource()) {
            return pinEmpty(source, tenant, expected, pinOwner, table);
        }
        long snapshotId = parseSnapshot(expected, source, table);
        if (table.snapshot(snapshotId) == null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Iceberg snapshot " + snapshotId + " of " + source.canonicalName()
                            + " is no longer available");
        }
        String actualSchema = schemaFingerprint(table);
        if (!actualSchema.equals(expected.schemaFingerprint())) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg source " + source.canonicalName()
                            + " changed schema since planning");
        }
        String tag = tagName(pinOwner, snapshotId);
        SnapshotRef existing = table.refs().get(tag);
        if (existing != null) {
            requireExact(existing, snapshotId, tag);
        } else {
            try {
                table.manageSnapshots().createTag(tag, snapshotId)
                        .setMaxRefAgeMs(tag, Long.MAX_VALUE).commit();
            } catch (RuntimeException failure) {
                throw new MaterializationSourceException(
                        MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                        "Could not pin Iceberg snapshot " + snapshotId
                                + " of " + source.canonicalName(), failure);
            }
            table.refresh();
            requireExact(table.refs().get(tag), snapshotId, tag);
        }
        return new PinnedSource(tenant, source, expected, pinOwner);
    }

    private static PinnedSource pinEmpty(SourceRef source, String tenant,
            SourceSnapshotRef expected, String pinOwner, Table table) {
        if (table.currentSnapshot() != null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg source " + source.canonicalName()
                            + " gained a data snapshot since planning");
        }
        String identity = emptyIdentity(table);
        if (!expected.snapshotToken().equals(SourceSnapshotRef.EMPTY_TOKEN_PREFIX + identity)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg empty identity of " + source.canonicalName()
                            + " changed since planning");
        }
        String actualSchema = schemaFingerprint(table);
        if (!actualSchema.equals(expected.schemaFingerprint())) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg source " + source.canonicalName()
                            + " changed schema since planning");
        }
        return new PinnedSource(tenant, source, expected, pinOwner);
    }

    @Override
    public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode) {
        requireSameSource(from, to);
        SourceRef source = from.source();
        requireSource(source);
        if (from.snapshot().isEmptySource() || to.snapshot().isEmptySource()) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg source " + source.canonicalName()
                            + " has no change-set interval from an empty snapshot");
        }
        if (!from.snapshot().hasSameShape(to.snapshot())) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg source " + source.canonicalName()
                            + " changed schema or policy shape inside the change interval");
        }
        MaterializationCapabilities capabilities = capabilities(source);
        if (!capabilities.supports(mode)) {
            throw unsupported(source, mode);
        }
        Table table = load(source);
        long fromId = snapshotId(from, table);
        long toId = snapshotId(to, table);
        if (!sameCurrentShape(table, from.snapshot(), to.snapshot())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Iceberg source " + source.canonicalName() + " changed schema since planning");
        }
        List<PartitionChange> changedPartitions;
        if (mode == ChangeSetMode.APPEND_ONLY) {
            requireAppendOnly(table, fromId, toId, source);
            changedPartitions = List.of();
        } else if (mode == ChangeSetMode.PARTITION_REPLACE) {
            requirePartitionReplaceable(table, source);
            changedPartitions = changedPartitions(table, fromId, toId, source);
        } else {
            throw unsupported(source, mode);
        }
        String fingerprint = changeFingerprint(table, source, from.snapshot(), to.snapshot(), mode, changedPartitions);
        return new ChangeSetPlan(source, from.snapshot(), to.snapshot(), mode,
                fingerprint, Instant.now(), changedPartitions);
    }

    @Override
    public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
        plan.requirePinnedEndpoints(from, to);
        if (plan.mode() == ChangeSetMode.AFFECTED_KEY) {
            var grouping = IcebergAffectedKeyProof.grouping(from, to, plan);
            return IcebergAffectedKeyProof.verified(compareAffectedKeys(from, to, grouping), plan);
        }
        SourceRef source = plan.source();
        requireSource(source);
        Table table = load(source);
        long fromId = snapshotId(from, table);
        long toId = snapshotId(to, table);
        List<PartitionChange> actual;
        boolean complete;
        switch (plan.mode()) {
            case PARTITION_REPLACE -> {
                requirePartitionReplaceable(table, source);
                actual = changedPartitions(table, fromId, toId, source);
                complete = plan.changedPartitions().equals(actual);
            }
            case APPEND_ONLY -> {
                actual = List.of();
                complete = appendOnly(table, fromId, toId, source);
            }
            default -> throw unsupported(source, plan.mode());
        }
        Table current = load(source);
        snapshotId(from, current);
        snapshotId(to, current);
        complete = complete && sameCurrentShape(current, plan.fromSnapshot(), plan.toSnapshot())
                && Sha256Digests.equalSha256(plan.planFingerprint(), changeFingerprint(current, plan.source(),
                        plan.fromSnapshot(), plan.toSnapshot(), plan.mode(), actual));
        return new ChangeProof(source, plan.fromSnapshot().snapshotToken(), plan.toSnapshot().snapshotToken(),
                plan.mode(), Sha256Digests.sha256Hex(plan.planFingerprint() + "|verified|" + complete),
                STRATEGY_VERSION, Instant.now(), complete);
    }

    @Override
    public RetainedReadRelease.Receipt releaseRetainedRead(RetainedReadRelease.Request request) {
        requireSource(request.pin().source());
        return reads.runOrdinaryMutation(tableName(request.pin().source()), () ->
                IcebergRetainedReadRelease.release(catalog, () -> load(request.pin().source()), request,
                        tagName(request.pin().pinOwner(), request.selectedSnapshot())));
    }

    @Override
    public void unpin(PinnedSource pinned) {
        requireSource(pinned.source());
        if (pinned.snapshot().isEmptySource()) {
            return;
        }
        reads.runOrdinaryMutation(tableName(pinned.source()), () -> unpinOrdinary(pinned));
    }

    private void unpinOrdinary(PinnedSource pinned) {
        Table table = load(pinned.source());
        long snapshotId = parseSnapshot(pinned.snapshot(), pinned.source(), table);
        String tag = tagName(pinned.pinOwner(), snapshotId);
        SnapshotRef existing = table.refs().get(tag);
        if (existing == null) {
            return;
        }
        requireExact(existing, snapshotId, tag);
        try {
            table.manageSnapshots().removeTag(tag).commit();
        } catch (RuntimeException failure) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Could not release Iceberg pin " + tag + " of "
                            + pinned.source().canonicalName(), failure);
        }
    }

    private long snapshotId(PinnedSource pinned, Table table) {
        long snapshotId = parseSnapshot(pinned.snapshot(), pinned.source(), table);
        if (table.snapshot(snapshotId) == null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Iceberg snapshot " + snapshotId + " of "
                            + pinned.source().canonicalName() + " is no longer available");
        }
        String tag = tagName(pinned.pinOwner(), snapshotId);
        var retained = table.refs().get(tag);
        requireExact(retained, snapshotId, tag);
        if (!Long.valueOf(Long.MAX_VALUE).equals(retained.maxRefAgeMs())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Materialization proof requires a non-expiring snapshot hold");
        }
        return snapshotId;
    }

    private static long parseSnapshot(SourceSnapshotRef snapshot, SourceRef source, Table table) {
        return IcebergMaterializationSnapshotIdentity.exact(snapshot.snapshotToken())
                ? IcebergMaterializationSnapshotIdentity.requireToken(table, snapshot.snapshotToken())
                : parseSnapshot(snapshot, source);
    }

    /** Exact selected physical identity, independent of the requested materialization strategy. */
    @Override
    public SourceSnapshotRef describeExactSelected(SourceRef source, String tenant,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(policyFingerprint, "policyFingerprint");
        Table table = load(source);
        return IcebergMaterializationSnapshotIdentity.describeSelected(table, source, selected, policyFingerprint,
                schemaFingerprint(table), physicalTableUuid(table));
    }

    @Override
    public Optional<RetainedReadContract> originalRetainedReadContract() {
        return Optional.of(RetainedReadContract.ORIGINAL_ICEBERG_ROLE_HOLDS_V1);
    }

    @Override
    public Optional<SourceSnapshotRef> describeOriginalRetainedFull(SourceRef source, String tenant,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(policyFingerprint, "policyFingerprint");
        Table table = load(source);
        if (selected.statisticsVersion().isEmpty()
                || !IcebergRetainedReadRelease.supportsOriginalRetention(catalog, table)) {
            return Optional.empty();
        }
        return Optional.of(IcebergMaterializationSnapshotIdentity.describeSelected(table, source, selected,
                policyFingerprint, schemaFingerprint(table), physicalTableUuid(table)));
    }

    @Override
    public boolean recognizesExactReadToken(SourceSnapshotRef snapshot) {
        return CONNECTOR_ID.equals(snapshot.connectorId())
                && IcebergMaterializationSnapshotIdentity.exact(snapshot.snapshotToken());
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection observeExactSnapshot(
            SourceRef source, String tenant, SourceSnapshotRef expected) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireExpected(source, expected);
        return IcebergMaterializationSnapshotIdentity.observeExact(source, expected, () -> load(source),
                IcebergMaterializationSourceProvider::schemaFingerprint);
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection resolveExactSnapshot(
            PinnedSource source) {
        requireSource(source.source());
        Table table = load(source.source());
        var read = IcebergMaterializationSnapshotIdentity.retainedRead(
                table, source, snapshotId(source, table), schemaFingerprint(table));
        Table current = load(source.source());
        IcebergMaterializationSnapshotIdentity.requireHeldShape(
                current, source, snapshotId(source, current), schemaFingerprint(current));
        return read;
    }

    @Override
    public ChangeSetPlan affectedKeyChangeSet(PinnedSource from, PinnedSource to, List<String> grouping) {
        var evidence = compareAffectedKeys(from, to, grouping);
        return new ChangeSetPlan(from.source(), from.snapshot(), to.snapshot(), ChangeSetMode.AFFECTED_KEY,
                evidence.fingerprint(), Instant.now(), List.of(), Optional.of(evidence.membership()));
    }

    IcebergAffectedKeyProof.Evidence compareAffectedKeys(PinnedSource from, PinnedSource to, List<String> grouping) {
        requireSameSource(from, to);
        requireSource(from.source());
        Table table = load(from.source());
        if (IcebergFormatVersions.extract(table) != 2 || !from.snapshot().hasSameShape(to.snapshot())
                || !sameCurrentShape(table, from.snapshot(), to.snapshot())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Affected-key proof requires unchanged Iceberg v2 schema and policy");
        }
        snapshotId(from, table);
        snapshotId(to, table);
        var evidence = IcebergAffectedKeyProof.compare(table, from, to, grouping);
        Table current = load(from.source());
        snapshotId(from, current);
        snapshotId(to, current);
        if (!sameCurrentShape(current, from.snapshot(), to.snapshot())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Affected-key source shape changed while reading retained endpoints");
        }
        return evidence;
    }

    private static long parseSnapshot(SourceSnapshotRef snapshot, SourceRef source) {
        return parseSnapshotToken(snapshot.snapshotToken(), source);
    }

    private static long parseSnapshotToken(String token, SourceRef source) {
        try {
            return Long.parseLong(token);
        } catch (NumberFormatException invalid) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Invalid Iceberg snapshot token for " + source.canonicalName()
                            + ": " + token, invalid);
        }
    }

    private static void requireExpected(SourceRef source, SourceSnapshotRef expected) {
        if (expected == null) {
            throw new IllegalArgumentException("expected snapshot must not be null");
        }
        if (!CONNECTOR_ID.equals(expected.connectorId())) {
            throw new IllegalArgumentException(
                    "Expected snapshot connector " + expected.connectorId() + " is not Iceberg");
        }
    }

    private static void requireAppendOnly(
            Table table, long fromId, long toId, SourceRef source) {
        if (!appendOnly(table, fromId, toId, source)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Iceberg change interval " + fromId + ".." + toId + " of "
                            + source.canonicalName() + " is not append-only");
        }
    }

    private static boolean appendOnly(Table table, long fromId, long toId, SourceRef source) {
        if (fromId == toId) {
            requireSnapshot(table, fromId, source);
            return true;
        }
        List<Snapshot> range = snapshotsAfter(table, fromId, toId, source);
        for (Snapshot snapshot : range) {
            if (!"append".equals(snapshot.operation())) {
                return false;
            }
            if (!snapshot.deleteManifests(table.io()).isEmpty()) {
                return false;
            }
        }
        return true;
    }

    private static List<Snapshot> snapshotsAfter(
            Table table, long fromId, long toId, SourceRef source) {
        requireSnapshot(table, fromId, source);
        Snapshot current = requireSnapshot(table, toId, source);
        List<Snapshot> range = new ArrayList<>();
        while (current != null && current.snapshotId() != fromId) {
            range.add(current);
            Long parent = current.parentId();
            current = parent == null ? null : table.snapshot(parent);
        }
        if (current == null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg snapshot " + fromId + " is not an ancestor of " + toId
                            + " for " + source.canonicalName());
        }
        return range;
    }

    private static Snapshot requireSnapshot(Table table, long id, SourceRef source) {
        Snapshot snapshot = table.snapshot(id);
        if (snapshot == null) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Iceberg snapshot " + id + " of " + source.canonicalName() + " is no longer available");
        }
        return snapshot;
    }

    private static boolean sameCurrentShape(Table table, SourceSnapshotRef from, SourceSnapshotRef to) {
        String shape = schemaFingerprint(table);
        return Sha256Digests.equalSha256(shape, from.schemaFingerprint())
                && Sha256Digests.equalSha256(shape, to.schemaFingerprint());
    }

    private static boolean partitionReplaceSupported(Table table) {
        PartitionSpec spec = table.spec();
        return spec.isPartitioned()
                && spec.fields().stream().allMatch(field -> field.transform().isIdentity());
    }

    private static void requirePartitionReplaceable(Table table, SourceRef source) {
        if (!partitionReplaceSupported(table)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg source " + source.canonicalName()
                            + " has no identity-partitioned spec for partition replacement");
        }
    }

    /**
     * Collects the partitions whose files were added or removed in the interval.
     *
     * <p>Only identity partition specs are accepted, so a partition value maps
     * directly to one source column. The result is ordered canonically so that
     * planning and verification derive exactly the same list.</p>
     */
    private static List<PartitionChange> changedPartitions(
            Table table, long fromId, long toId, SourceRef source) {
        if (fromId == toId) {
            requireSnapshot(table, fromId, source);
            return List.of();
        }
        PartitionSpec spec = table.spec();
        Map<PartitionChange, String> changes = new LinkedHashMap<>();
        for (Snapshot snapshot : snapshotsAfter(table, fromId, toId, source)) {
            collectPartitions(table, spec, snapshot.addedDataFiles(table.io()), changes, source);
            collectPartitions(table, spec, snapshot.removedDataFiles(table.io()), changes, source);
            // A merge-on-read delete changes the rows of its partition without
            // touching any data file, so delete-file partitions are changes too.
            collectPartitions(table, spec, snapshot.addedDeleteFiles(table.io()), changes, source);
            collectPartitions(table, spec, snapshot.removedDeleteFiles(table.io()), changes, source);
        }
        // Keep the historical order for ordinary partitions, with a typed tie-breaker
        // so punctuation in values cannot collapse distinct legitimate partitions.
        return changes.entrySet().stream()
                .sorted(Map.Entry.<PartitionChange, String>comparingByValue(Comparator.naturalOrder())
                        .thenComparing(Map.Entry::getKey, IcebergMaterializationSourceProvider::comparePartitions))
                .map(Map.Entry::getKey)
                .toList();
    }

    private static void collectPartitions(Table table, PartitionSpec spec,
            Iterable<? extends ContentFile<?>> files, Map<PartitionChange, String> changes,
            SourceRef source) {
        Types.StructType partitionType = spec.partitionType();
        for (ContentFile<?> file : files) {
            if (file.specId() != spec.specId()) {
                throw new MaterializationSourceException(
                        MaterializationSourceFailureReason.SHAPE_MISMATCH,
                        "Iceberg content file of " + source.canonicalName()
                                + " uses partition spec " + file.specId()
                                + " instead of " + spec.specId());
            }
            List<PartitionValue> values = new ArrayList<>(spec.fields().size());
            for (int index = 0; index < spec.fields().size(); index++) {
                PartitionField field = spec.fields().get(index);
                String column = table.schema().findColumnName(field.sourceId());
                if (column == null) {
                    throw new MaterializationSourceException(
                            MaterializationSourceFailureReason.SHAPE_MISMATCH,
                            "Iceberg partition field " + field.name() + " of "
                                    + source.canonicalName() + " has no source column");
                }
                Types.NestedField partitionField = partitionType.fields().get(index);
                Object value = file.partition().get(index,
                        partitionField.type().typeId().javaClass());
                values.add(new PartitionValue(column, literal(partitionField, value, source)));
            }
            PartitionChange change = new PartitionChange(values);
            changes.computeIfAbsent(change, item -> partitionFingerprint(List.of(item)));
        }
    }

    private static String literal(
            Types.NestedField field, Object value, SourceRef source) {
        if (value == null) {
            return null;
        }
        return switch (field.type().typeId()) {
            case INTEGER -> ((Number) value).longValue() + "";
            case LONG -> ((Number) value).longValue() + "";
            case DATE -> "DATE '" + LocalDate.ofEpochDay(((Number) value).longValue()) + "'";
            case STRING -> "'" + value.toString().replace("'", "''") + "'";
            case BOOLEAN -> ((Boolean) value) ? "TRUE" : "FALSE";
            case DECIMAL -> decimalPartitionLiteral((BigDecimal) value, source);
            default -> throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg partition type " + field.type() + " of " + source.canonicalName()
                            + " cannot be expressed as a SQL literal");
        };
    }

    private static String decimalPartitionLiteral(BigDecimal value, SourceRef source) {
        try {
            String exact = SqlNumericLiterals.decimal(value);
            if (value.scale() == 0) {
                try {
                    // Preserve the existing plan text for integral values already representable as BIGINT.
                    value.longValueExact();
                    return value.toPlainString();
                } catch (ArithmeticException outsideBigint) {
                    return exact;
                }
            }
            return exact;
        } catch (IllegalArgumentException invalid) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg decimal partition of " + source.canonicalName()
                            + " cannot be expressed as a supported exact SQL literal", invalid);
        }
    }

    private static int comparePartitions(PartitionChange left, PartitionChange right) {
        int count = Integer.compare(left.values().size(), right.values().size());
        if (count != 0) {
            return count;
        }
        Comparator<String> values = Comparator.nullsFirst(Comparator.naturalOrder());
        for (int index = 0; index < left.values().size(); index++) {
            PartitionValue a = left.values().get(index);
            PartitionValue b = right.values().get(index);
            int column = a.column().compareTo(b.column());
            int result = column == 0 ? values.compare(a.literal(), b.literal()) : column;
            if (result != 0) {
                return result;
            }
        }
        return 0;
    }

    private static String changeFingerprint(Table table, SourceRef source, SourceSnapshotRef from, SourceSnapshotRef to,
            ChangeSetMode mode, List<PartitionChange> partitions) {
        MessageDigest digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "iceberg-change-set-v4");
        Sha256Digests.updateUtf8Frame(digest, source.connectorId());
        Sha256Digests.updateUtf8Frame(digest, source.catalog());
        Sha256Digests.updateUtf8Frame(digest, source.schema());
        Sha256Digests.updateUtf8Frame(digest, source.table());
        Sha256Digests.updateUtf8Frame(digest, physicalTableUuid(table));
        Sha256Digests.updateUtf8Frame(digest, table.location());
        Sha256Digests.updateUtf8Frame(digest, from.snapshotToken());
        Sha256Digests.updateUtf8Frame(digest, to.snapshotToken());
        Sha256Digests.updateUtf8Frame(digest, from.schemaFingerprint());
        Sha256Digests.updateUtf8Frame(digest, to.schemaFingerprint());
        Sha256Digests.updateUtf8Frame(digest, from.policyFingerprint());
        Sha256Digests.updateUtf8Frame(digest, to.policyFingerprint());
        Sha256Digests.updateUtf8Frame(digest, mode.name());
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(partitions.size()).array());
        for (PartitionChange partition : partitions) {
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(partition.values().size()).array());
            for (PartitionValue value : partition.values()) {
                Sha256Digests.updateUtf8Frame(digest, value.column());
                Sha256Digests.updateUtf8Frame(digest, value.literal());
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String physicalTableUuid(Table table) {
        java.util.UUID uuid;
        try {
            uuid = table.uuid();
        } catch (UnsupportedOperationException unavailable) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Iceberg table has no physical UUID: " + table.name(), unavailable);
        }
        if (uuid == null) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Iceberg table has no physical UUID: " + table.name());
        }
        return uuid.toString();
    }

    private static String partitionFingerprint(List<PartitionChange> partitions) {
        StringBuilder canonical = new StringBuilder();
        for (PartitionChange change : partitions) {
            canonical.append('[');
            for (PartitionValue value : change.values()) {
                canonical.append(value.column()).append('=')
                        .append(value.literal() == null ? "\\N" : value.literal())
                        .append(',');
            }
            canonical.append(']');
        }
        return canonical.toString();
    }

    private static SchemaTableName tableName(SourceRef source) {
        return new SchemaTableName(source.schema(), source.table());
    }

    private Table load(SourceRef source) {
        reads.requireOrdinaryTable(tableName(source));
        try {
            Table table = catalog.loadTable(TableIdentifier.of(source.schema(), source.table()));
            table.refresh();
            return table;
        } catch (RuntimeException failure) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Iceberg table " + source.canonicalName() + " is not readable", failure);
        }
    }

    private void requireSource(SourceRef source) {
        if (source == null) {
            throw new IllegalArgumentException("source must not be null");
        }
        if (!CONNECTOR_ID.equals(source.connectorId())) {
            throw new IllegalArgumentException(
                    "Source connector " + source.connectorId() + " is not Iceberg");
        }
        if (!catalogName.equals(source.catalog())) {
            throw new IllegalArgumentException(
                    "Source catalog " + source.catalog() + " is not " + catalogName);
        }
    }

    private static void requireSameSource(PinnedSource from, PinnedSource to) {
        if (from == null || to == null) {
            throw new IllegalArgumentException("from and to must not be null");
        }
        if (!from.source().equals(to.source()) || !from.tenant().equals(to.tenant())) {
            throw new IllegalArgumentException("change-set endpoints belong to different source or tenant");
        }
    }

    private static String schemaFingerprint(Table table) {
        StringBuilder canonical = new StringBuilder("iceberg-schema:")
                .append(table.schema().schemaId())
                .append('|').append(table.spec().specId());
        for (Types.NestedField field : table.schema().asStruct().fields()) {
            canonical.append('|').append(field.fieldId()).append(':')
                    .append(field.name()).append(':').append(field.type())
                    .append(':').append(field.isRequired() ? "R" : "O");
        }
        Set<Integer> identifiers = table.schema().identifierFieldIds();
        identifiers.stream().sorted().forEach(id -> canonical.append("|id:").append(id));
        for (PartitionField field : table.spec().fields()) {
            canonical.append("|p:").append(field.sourceId()).append(':')
                    .append(field.fieldId()).append(':').append(field.name())
                    .append(':').append(field.transform());
        }
        return Sha256Digests.sha256Hex(canonical.toString());
    }

    private static String emptyIdentity(Table table) {
        if (!(table instanceof HasTableOperations operations)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Iceberg table " + table.name() + " has no table operations");
        }
        String uuid = operations.operations().current().uuid();
        if (uuid == null || uuid.isBlank()) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Iceberg table " + table.name() + " has no table UUID");
        }
        return Sha256Digests.sha256Hex(uuid + "\0" + table.location() + "\0EMPTY");
    }

    private static MaterializationSourceException unsupported(
            SourceRef source, ChangeSetMode mode) {
        return new MaterializationSourceException(
                MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                "Iceberg source " + source.canonicalName()
                        + " does not support change-set mode " + mode);
    }
}
