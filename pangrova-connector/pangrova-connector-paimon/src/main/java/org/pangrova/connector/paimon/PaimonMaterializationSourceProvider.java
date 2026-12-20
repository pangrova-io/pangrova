package org.pangrova.connector.paimon;

import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.tag.Tag;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.paimon.handle.PaimonRetainedTag;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Paimon materialization source contract.
 *
 * <p>Snapshots are held by an attempt-scoped Paimon tag. Append-only intervals
 * are only provable for non-primary-key tables whose commits are all
 * {@link Snapshot.CommitKind#APPEND}; primary-key tables merge changelogs and
 * therefore fail closed instead of being treated as appends.</p>
 */
public final class PaimonMaterializationSourceProvider implements SourceProvider, OrdinarySourceHoldObserver {

    private static final String CONNECTOR_ID = "paimon";
    private static final String STRATEGY_VERSION = "paimon-append-v2";
    private static final String EXACT_TOKEN_PREFIX = "paimon-snapshot-v1:";

    private final Catalog catalog;
    private final String catalogName;

    /**
     * Creates the provider over a resolved Paimon catalog.
     *
     * @param catalogName logical catalog name reported in source references
     * @param catalog Paimon catalog used for snapshots and manifests
     */
    public PaimonMaterializationSourceProvider(String catalogName, Catalog catalog) {
        if (catalogName == null || catalogName.isBlank()) {
            throw new IllegalArgumentException("catalogName must not be blank");
        }
        this.catalogName = catalogName;
        this.catalog = Objects.requireNonNull(catalog, "catalog");
    }

    @Override
    public String connectorId() {
        return CONNECTOR_ID;
    }

    @Override
    public MaterializationCapabilities capabilities(SourceRef source) {
        requireSource(source);
        FileStoreTable table = load(source);
        boolean appendOnlyTable = table.primaryKeys().isEmpty();
        return new MaterializationCapabilities(
                MaterializationCapabilities.CURRENT_VERSION,
                true,
                appendOnlyTable,
                true,
                false,
                false,
                false,
                true,
                true);
    }

    @Override
    public SourceSnapshotRef describe(SourceRef source, String tenant, String snapshotToken,
            String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(snapshotToken, "snapshotToken");
        requireText(policyFingerprint, "policyFingerprint");
        FileStoreTable table = load(source);
        long snapshotId = parseToken(snapshotToken, source, table);
        if (!table.snapshotManager().snapshotExists(snapshotId)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Paimon snapshot " + snapshotId + " of " + source.canonicalName()
                            + " is not available");
        }
        String token = exactToken(snapshotToken) ? snapshotToken : Long.toString(snapshotId);
        return new SourceSnapshotRef(CONNECTOR_ID, token,
                schemaFingerprint(table.schema()), policyFingerprint, Instant.now(), true);
    }

    @Override
    public PinnedSource pin(SourceRef source, String tenant, SourceSnapshotRef expected,
            String pinOwner) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(pinOwner, "pinOwner");
        requireExpected(expected);
        FileStoreTable table = load(source);
        String token = expected.snapshotToken();
        long snapshotId = tokenSnapshotId(token, source);
        PinnedSource pinned = new PinnedSource(tenant, source, expected, pinOwner);
        String tag = tagName(pinOwner, snapshotId);
        var existing = table.tagManager().get(tag);
        if (exactToken(token) && existing.isPresent()) {
            // A completed acquisition may outlive the ordinary snapshot metadata.
            // Only its exact original, still-held tag can replay that acquisition.
            parseHeldToken(token, source, table);
        } else {
            parseToken(token, source, table);
            if (!table.snapshotManager().snapshotExists(snapshotId)) {
                throw new MaterializationSourceException(
                        MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                        "Paimon snapshot " + snapshotId + " of " + source.canonicalName()
                                + " is no longer available");
            }
        }
        String actualSchema = schemaFingerprint(table.schema());
        if (!actualSchema.equals(expected.schemaFingerprint())) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Paimon source " + source.canonicalName()
                            + " changed schema since planning");
        }
        if (existing.isPresent()) {
            requireHeldTag(table, pinned, snapshotId, tag, existing.orElseThrow());
        } else {
            try {
                table.createTag(tag, snapshotId, null);
            } catch (RuntimeException failure) {
                throw new MaterializationSourceException(
                        MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                        "Could not pin Paimon snapshot " + snapshotId + " of "
                                + source.canonicalName(), failure);
            }
            var reopened = load(source);
            if (exactToken(token)) {
                retainedTag(pinned, reopened);
            } else {
                snapshotId(pinned, reopened);
            }
        }
        return pinned;
    }

    @Override
    public Optional<OrdinarySourceHoldObserver> ordinaryHoldObserver() {
        return Optional.of(this);
    }

    @Override
    public Selection select(PinnedSource intended) {
        var table = ordinarySelectedTable(intended);
        long snapshotId = parseToken(intended.snapshot().snapshotToken(), intended.source(), table);
        return ordinarySelection(intended, table, requireSnapshot(table, snapshotId, intended.source()));
    }

    @Override
    public Acquisition acquireObservation(Selection selected) {
        var intended = selected.intended();
        var table = ordinarySelectedTable(intended);
        long id = parseToken(intended.snapshot().snapshotToken(), intended.source(), table);
        var tag = originalTag(intended, table, id);
        // Ordinary acquisition uses a tag without a finite retention duration.
        // A finite historical hold is not evidence for a new durable observation.
        var actual = ordinarySelection(intended, table, tag.trimToSnapshot());
        if (tag.getTagTimeRetained() != null || !actual.equals(selected)) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Paimon ordinary hold differs from its original selected physical identity");
        }
        return new Acquisition(actual, Instant.now());
    }

    @Override
    public ReleaseObservation observeRelease(Selection selected) {
        var intended = selected.intended();
        requireSource(intended.source());
        if (!intended.snapshot().pinnable() || exactToken(intended.snapshot().snapshotToken())
                || intended.snapshot().isEmptySource()) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Ordinary release requires the existing ordinary physical snapshot");
        }
        var table = load(intended.source());
        long id = tokenSnapshotId(intended.snapshot().snapshotToken(), intended.source());
        String tag = tagName(intended.pinOwner(), id);
        if (id != selected.snapshotId() || !tag.equals(selected.holderReference())
                || !table.uuid().equals(selected.tableUuid())
                || !table.location().toString().equals(selected.tableLocation())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Paimon ordinary release differs from its original selected physical identity");
        }
        if (table.tagManager().get(tag).isPresent()) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Paimon ordinary hold is still present after release");
        }
        return new ReleaseObservation(selected, Instant.now());
    }

    private FileStoreTable ordinarySelectedTable(PinnedSource intended) {
        requireSource(intended.source());
        requireExpected(intended.snapshot());
        if (!intended.snapshot().pinnable() || exactToken(intended.snapshot().snapshotToken())
                || intended.snapshot().isEmptySource()) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Ordinary observation requires the existing ordinary physical snapshot");
        }
        var table = load(intended.source());
        if (!schemaFingerprint(table.schema()).equals(intended.snapshot().schemaFingerprint())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Paimon source shape differs from its ordinary selected snapshot");
        }
        return table;
    }

    private static Selection ordinarySelection(PinnedSource intended, FileStoreTable table, Snapshot snapshot) {
        return new Selection(intended, snapshot.id(), PaimonReadBinder.identity(table, snapshot),
                table.uuid(), table.location().toString(), tagName(intended.pinOwner(), snapshot.id()));
    }

    @Override
    public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode) {
        requireSameSource(from, to);
        SourceRef source = from.source();
        requireSource(source);
        if (!from.snapshot().hasSameShape(to.snapshot())) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Paimon source " + source.canonicalName()
                            + " changed schema or policy shape inside the change interval");
        }
        MaterializationCapabilities capabilities = capabilities(source);
        if (!capabilities.supports(mode) || mode != ChangeSetMode.APPEND_ONLY) {
            throw unsupported(source, mode);
        }
        FileStoreTable table = load(source);
        Snapshot before = heldIntervalBase(from, table);
        Snapshot target = heldSnapshot(to, table);
        if (!sameCurrentShape(table, from.snapshot(), to.snapshot())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Paimon source " + source.canonicalName() + " changed schema since planning");
        }
        requireAppendOnly(table, before, target, source);
        String fingerprint = changeFingerprint(table, source, from.snapshot(), to.snapshot(), mode);
        return new ChangeSetPlan(source, from.snapshot(), to.snapshot(), mode,
                fingerprint, Instant.now(), List.of());
    }

    @Override
    public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
        plan.requirePinnedEndpoints(from, to);
        SourceRef source = plan.source();
        requireSource(source);
        if (plan.mode() != ChangeSetMode.APPEND_ONLY) {
            throw unsupported(source, plan.mode());
        }
        FileStoreTable table = load(source);
        Snapshot before = heldIntervalBase(from, table);
        Snapshot target = heldSnapshot(to, table);
        boolean intervalComplete = appendOnly(table, before, target, source);
        FileStoreTable current = load(source);
        heldIntervalBase(from, current);
        snapshotId(to, current);
        boolean complete = intervalComplete && sameCurrentShape(current, plan.fromSnapshot(), plan.toSnapshot())
                && Sha256Digests.equalSha256(plan.planFingerprint(),
                        changeFingerprint(current, source, plan.fromSnapshot(), plan.toSnapshot(), plan.mode()));
        return new ChangeProof(source, plan.fromSnapshot().snapshotToken(), plan.toSnapshot().snapshotToken(),
                plan.mode(), Sha256Digests.sha256Hex(plan.planFingerprint() + "|verified|" + complete),
                STRATEGY_VERSION, Instant.now(), complete);
    }

    @Override
    public void unpin(PinnedSource pinned) {
        requireSource(pinned.source());
        FileStoreTable table = load(pinned.source());
        long snapshotId = parseHeldToken(pinned.snapshot().snapshotToken(), pinned.source(), table);
        String tag = tagName(pinned.pinOwner(), snapshotId);
        var existing = table.tagManager().get(tag);
        if (existing.isEmpty()) {
            return;
        }
        requireTagIdentity(table, pinned, snapshotId, tag, existing.orElseThrow());
        try {
            PaimonBranchTagOperations.deleteAndConfirm(table, tag);
        } catch (RuntimeException failure) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Could not release Paimon pin " + tag + " of "
                            + pinned.source().canonicalName(), failure);
        }
    }

    private long snapshotId(PinnedSource pinned, FileStoreTable table) {
        return heldSnapshot(pinned, table).id();
    }

    private static Snapshot heldSnapshot(PinnedSource pinned, FileStoreTable table) {
        return heldSnapshot(pinned, table, false);
    }

    /** The SDK delta scan starts after this original base, whose exact tag retains its metadata. */
    private static Snapshot heldIntervalBase(PinnedSource pinned, FileStoreTable table) {
        return heldSnapshot(pinned, table, true);
    }

    private static Snapshot heldSnapshot(PinnedSource pinned, FileStoreTable table, boolean intervalBase) {
        String token = pinned.snapshot().snapshotToken();
        long id = tokenSnapshotId(token, pinned.source());
        Snapshot snapshot;
        try {
            snapshot = PaimonReadSchema.readSnapshot(table, id);
        } catch (java.io.FileNotFoundException missing) {
            if (!intervalBase || !exactToken(token)) {
                throw unavailableSnapshot(id, pinned.source(), missing);
            }
            // A tag is sufficient for the lower exclusive endpoint only. Every later
            // snapshot, including the target, must still be available to the SDK delta scan.
            return originalTag(pinned, table, id).trimToSnapshot();
        }
        if (exactToken(token)) requirePhysicalToken(table, snapshot, token);
        originalTag(pinned, table, id);
        return snapshot;
    }

    private static Tag originalTag(PinnedSource pinned, FileStoreTable table, long id) {
        String tag = tagName(pinned.pinOwner(), id);
        Tag observed = table.tagManager().get(tag).orElseThrow(() -> missingHold(tag));
        requireHeldTag(table, pinned, id, tag, observed);
        return observed;
    }

    private static boolean sameCurrentShape(FileStoreTable table, SourceSnapshotRef from, SourceSnapshotRef to) {
        String shape = schemaFingerprint(table.schema());
        return Sha256Digests.equalSha256(shape, from.schemaFingerprint())
                && Sha256Digests.equalSha256(shape, to.schemaFingerprint());
    }

    private static String changeFingerprint(FileStoreTable table, SourceRef source, SourceSnapshotRef from,
            SourceSnapshotRef to, ChangeSetMode mode) {
        MessageDigest digest = Sha256Digests.sha256();
        for (String value : List.of("paimon-change-set-v2", source.connectorId(), source.catalog(), source.schema(),
                source.table(), table.uuid(), table.location().toString(), from.snapshotToken(), to.snapshotToken(),
                from.schemaFingerprint(), to.schemaFingerprint(), from.policyFingerprint(), to.policyFingerprint(),
                mode.name())) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void requireAppendOnly(
            FileStoreTable table, Snapshot before, Snapshot target, SourceRef source) {
        if (!appendOnly(table, before, target, source)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Paimon change interval " + before.id() + ".." + target.id() + " of "
                            + source.canonicalName() + " is not append-only");
        }
    }

    private static boolean appendOnly(
            FileStoreTable table, Snapshot before, Snapshot target, SourceRef source) {
        long fromId = before.id();
        long toId = target.id();
        if (!table.primaryKeys().isEmpty() || fromId > toId) {
            return false;
        }
        if (toId - fromId > PaimonScanBudget.MAX_METADATA_CANDIDATES || toId == Long.MAX_VALUE) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Paimon materialization interval exceeds the supported split planning snapshot budget");
        }
        long schemaId = table.schema().id();
        if (before.schemaId() != schemaId) return false;
        for (long id = fromId; id < toId;) {
            if (Thread.currentThread().isInterrupted()) {
                throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                        "Paimon materialization interval proof was interrupted");
            }
            ++id;
            Snapshot snapshot = id == toId ? target : requireSnapshot(table, id, source);
            if (snapshot.schemaId() != schemaId || snapshot.commitKind() != Snapshot.CommitKind.APPEND) {
                return false;
            }
        }
        return true;
    }

    private static Snapshot requireSnapshot(FileStoreTable table, long id, SourceRef source) {
        try {
            return PaimonReadSchema.readSnapshot(table, id);
        } catch (java.io.FileNotFoundException missing) {
            throw unavailableSnapshot(id, source, missing);
        }
    }

    private static MaterializationSourceException unavailableSnapshot(long id, SourceRef source,
            java.io.FileNotFoundException missing) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                "Paimon snapshot " + id + " of " + source.canonicalName() + " is no longer available", missing);
    }

    private static boolean exactToken(String token) {
        return token.startsWith(EXACT_TOKEN_PREFIX);
    }

    private static String exactToken(FileStoreTable table, Snapshot snapshot) {
        return EXACT_TOKEN_PREFIX + snapshot.id() + ":" + PaimonReadBinder.identity(table, snapshot);
    }

    private static long parseToken(String token, SourceRef source, FileStoreTable table) {
        long id = tokenSnapshotId(token, source);
        if (exactToken(token)) {
            requirePhysicalToken(table, exactSnapshot(table, id), token);
        }
        return id;
    }

    private static long parseHeldToken(String token, SourceRef source, FileStoreTable table) {
        long id = tokenSnapshotId(token, source);
        if (exactToken(token)) {
            try {
                requirePhysicalToken(table,
                        PaimonReadSchema.readSnapshot(table, id), token);
            } catch (java.io.FileNotFoundException expired) {
                // Official SDK snapshot expiration can remove the ordinary snapshot while
                // the tag retains its original metadata and data. A retained read or
                // release still requires the exact embedded tag identity.
            }
        }
        return id;
    }

    private static long tokenSnapshotId(String token, SourceRef source) {
        if (!exactToken(token)) {
            return parseSnapshotToken(token, source);
        }
        int separator = token.indexOf(':', EXACT_TOKEN_PREFIX.length());
        if (separator < 0 || !Sha256Digests.isSha256Hex(token.substring(separator + 1))) {
            throw unavailable("Invalid Paimon exact materialization token");
        }
        return parseSnapshotToken(token.substring(EXACT_TOKEN_PREFIX.length(), separator), source);
    }

    private static void requirePhysicalToken(FileStoreTable table, Snapshot snapshot, String token) {
        if (!exactToken(table, snapshot).equals(token)) {
            throw unavailable("Paimon physical materialization snapshot identity changed");
        }
    }

    @Override
    public SourceSnapshotRef describeExactSelected(SourceRef source, String tenant,
            ConnectorReadSelection selected, String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(policyFingerprint, "policyFingerprint");
        if (!(selected.handle() instanceof PaimonTableHandle handle)
                || !source.schema().equals(handle.schemaName()) || !source.table().equals(handle.tableName())
                || handle.incrementalRange().isPresent() || handle.pushedLimit() != PaimonTableHandle.NO_LIMIT
                || selected.snapshotId().isEmpty() || selected.schemaIdentity().isEmpty()) {
            throw unavailable("Paimon materialization requires an exact selected data snapshot");
        }
        FileStoreTable table = load(source);
        Snapshot snapshot = exactSnapshot(table, selected.snapshotId().orElseThrow());
        String schema = schemaFingerprint(table.schema());
        if (!matchesSelectedSnapshot(table, snapshot, handle, selected, schema)) {
            throw unavailable("Paimon selected source differs from the exact physical materialization snapshot");
        }
        return new SourceSnapshotRef(CONNECTOR_ID, exactToken(table, snapshot), schema,
                policyFingerprint, Instant.now(), true);
    }

    private static boolean matchesSelectedSnapshot(FileStoreTable table, Snapshot snapshot, PaimonTableHandle handle,
            ConnectorReadSelection selected, String schema) {
        var identity = selected.schemaIdentity().orElseThrow().tableIdentity();
        return table.uuid().equals(handle.tableUuid()) && table.location().toString().equals(handle.tableLocation())
                && table.uuid().equals(identity.formatTableUuid())
                && table.location().toString().equals(identity.location())
                && schema.equals(handle.schemaFingerprint()) && schema.equals(identity.schemaFingerprint())
                && snapshot.schemaId() == table.schema().id()
                && org.apache.paimon.utils.JsonSerdeUtil.toFlatJson(table.rowType()).equals(handle.rowTypeJson())
                && handle.snapshotId().filter(id -> id == snapshot.id()).isPresent()
                && PaimonReadBinder.identity(table, snapshot).equals(selected.sourceIdentity());
    }

    @Override
    public boolean recognizesExactReadToken(SourceSnapshotRef snapshot) {
        return CONNECTOR_ID.equals(snapshot.connectorId()) && exactToken(snapshot.snapshotToken());
    }

    @Override
    public ConnectorReadSelection resolveExactSnapshot(PinnedSource pinned) {
        SourceRef source = pinned.source();
        requireSource(source);
        if (!recognizesExactReadToken(pinned.snapshot())) {
            throw unavailable("Paimon retained read requires an exact physical materialization token");
        }
        FileStoreTable table = load(source);
        var tag = retainedTag(pinned, table);
        var handle = PaimonTableHandleFactory.fromTable(source.schema(), source.table(), table).withRetainedTag(tag);
        var selected = PaimonReadBinder.bind(catalog, handle);
        Snapshot snapshot = PaimonReadSchema.readRetainedTag(table, tag);
        var bound = (PaimonTableHandle) selected.handle();
        String schema = schemaFingerprint(table.schema());
        if (!exactToken(table, snapshot).equals(pinned.snapshot().snapshotToken())
                || !schema.equals(pinned.snapshot().schemaFingerprint())
                || !matchesSelectedSnapshot(table, snapshot, bound, selected, schema)) {
            throw unavailable("Paimon retained materialization snapshot or schema changed");
        }
        FileStoreTable current = load(source);
        if (!retainedTag(pinned, current).equals(tag)
                || !schemaFingerprint(current.schema()).equals(pinned.snapshot().schemaFingerprint())) {
            throw unavailable("Paimon retained materialization schema changed while resolving the read");
        }
        return selected;
    }

    private static PaimonRetainedTag retainedTag(PinnedSource pinned, FileStoreTable table) {
        long id = parseHeldToken(pinned.snapshot().snapshotToken(), pinned.source(), table);
        String name = tagName(pinned.pinOwner(), id);
        Tag observed = table.tagManager().get(name).orElseThrow(() -> missingHold(name));
        requireHeldTag(table, pinned, id, name, observed);
        return new PaimonRetainedTag(name, id, PaimonReadBinder.identity(table, observed.trimToSnapshot()));
    }

    private static Snapshot exactSnapshot(FileStoreTable table, long id) {
        try {
            return PaimonReadSchema.readSnapshot(table, id);
        } catch (java.io.FileNotFoundException missing) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Paimon exact materialization snapshot is unavailable", missing);
        }
    }

    private static MaterializationSourceException unavailable(String message) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE, message);
    }

    private static long parseSnapshotToken(String token, SourceRef source) {
        try {
            long value = Long.parseLong(token);
            if (value <= 0 || !Long.toString(value).equals(token)) {
                throw new NumberFormatException("Snapshot token must be a canonical positive integer");
            }
            return value;
        } catch (NumberFormatException invalid) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Invalid Paimon snapshot token for " + source.canonicalName()
                            + ": " + token, invalid);
        }
    }

    private static void requireExpected(SourceSnapshotRef expected) {
        if (expected == null) {
            throw new IllegalArgumentException("expected snapshot must not be null");
        }
        if (!CONNECTOR_ID.equals(expected.connectorId())) {
            throw new IllegalArgumentException(
                    "Expected snapshot connector " + expected.connectorId() + " is not Paimon");
        }
    }

    private FileStoreTable load(SourceRef source) {
        try {
            Table table = PaimonTableIdentity.loadPhysical(catalog, source.schema(), source.table());
            if (!(table instanceof FileStoreTable fileStore)) {
                throw new MaterializationSourceException(
                        MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                        "Paimon table " + source.canonicalName()
                                + " is not a file-store table");
            }
            return fileStore;
        } catch (Catalog.TableNotExistException missing) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Paimon table " + source.canonicalName() + " does not exist", missing);
        }
    }

    private void requireSource(SourceRef source) {
        if (source == null) {
            throw new IllegalArgumentException("source must not be null");
        }
        if (!CONNECTOR_ID.equals(source.connectorId())) {
            throw new IllegalArgumentException(
                    "Source connector " + source.connectorId() + " is not Paimon");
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

    static String schemaFingerprint(TableSchema schema) {
        return org.pangrova.connector.paimon.handle.PaimonTableIdentity.schemaFingerprint(schema);
    }

    private static String tagName(String pinOwner, long snapshotId) {
        return SnapshotPinTags.MATERIALIZATION_PREFIX
                + Sha256Digests.sha256Hex(pinOwner).substring(0, 32) + '_' + snapshotId;
    }

    private static MaterializationSourceException missingHold(String tag) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                "Paimon materialization pin is missing or differs from its original snapshot: " + tag);
    }

    private static void requireTagIdentity(FileStoreTable table, PinnedSource pinned, long snapshotId,
            String tag, Tag observed) {
        if (observed.id() != snapshotId
                || (exactToken(pinned.snapshot().snapshotToken())
                    && !exactToken(table, observed.trimToSnapshot()).equals(pinned.snapshot().snapshotToken()))) {
            throw missingHold(tag);
        }
    }

    private static void requireHeldTag(FileStoreTable table, PinnedSource pinned, long snapshotId,
            String tag, Tag observed) {
        requireTagIdentity(table, pinned, snapshotId, tag, observed);
        if (observed.getTagTimeRetained() != null) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Paimon materialization requires a tag without a finite retention duration");
        }
    }

    private static MaterializationSourceException unsupported(
            SourceRef source, ChangeSetMode mode) {
        return new MaterializationSourceException(
                MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                "Paimon source " + source.canonicalName()
                        + " does not support change-set mode " + mode);
    }
}
