package org.pangrova.connector.lance;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Lance materialization source contract.
 *
 * <p>Every new hold names an exact accepted membership and has an independent
 * durable owner in the managed source authority. Numeric versions alone are
 * not immutable across table incarnations. Version {@code 0} has no accepted
 * publication. Physical CTAS dispatch requires a separate protected-source qualification.</p>
 *
 * <p>Lance does not expose an append-only proof over the write journal, so this
 * provider declares no change-set capability and fails closed instead of
 * inferring one from accepted versions.</p>
 */
public final class LanceMaterializationSourceProvider implements SourceProvider {

    private static final String CONNECTOR_ID = "lance";
    private static final String SCHEMA_PREFIX = "lance-schema:";

    private final String catalogName;
    private final LanceCatalogStore store;

    /** Uses the catalog's durable accepted-publication authority for source snapshots. */
    public LanceMaterializationSourceProvider(String catalogName, ManagedSourceCatalog authority) {
        if (catalogName == null || catalogName.isBlank()) {
            throw new IllegalArgumentException("catalogName must not be blank");
        }
        this.catalogName = catalogName;
        this.store = new LanceCatalogStore(Objects.requireNonNull(authority, "authority"));
    }

    @Override
    public String connectorId() {
        return CONNECTOR_ID;
    }

    @Override
    public MaterializationCapabilities capabilities(SourceRef source) {
        requireSource(source);
        return new MaterializationCapabilities(
                MaterializationCapabilities.CURRENT_VERSION,
                true,
                false,
                false,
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
        requireText(policyFingerprint, "policyFingerprint");
        requireText(snapshotToken, "snapshotToken");
        boolean exact = LanceRetainedSnapshotToken.retained(snapshotToken);
        long version = exact ? token(snapshotToken).version() : parseVersion(snapshotToken, source);
        LanceCatalogStore.Snapshot snapshot = loadExact(source, tenant, version);
        var selected = LanceRetainedSnapshotToken.from(snapshot.reference());
        if (exact && !selected.value().equals(snapshotToken)) throw unavailable(source, version);
        return describe(snapshot, policyFingerprint);
    }

    @Override
    public SourceSnapshotRef describeSelected(SourceRef source, String tenant, ConnectorReadSelection selected,
            String policyFingerprint) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(policyFingerprint, "policyFingerprint");
        if (selected.state() != ReadSnapshotState.SNAPSHOT || !(selected.handle() instanceof LanceTableHandle table)
                || !catalogName.equals(table.catalog()) || !tenant.equals(table.tenantId())
                || !new SchemaTableName(source.schema(), source.table()).equals(table.table())
                || table.version() != selected.snapshotId().orElse(-1L)) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance planner selection lacks an exact accepted source");
        }
        LanceCatalogStore.Snapshot accepted;
        try {
            // The already-bound physical selector, not a fresh logical-name lookup.
            accepted = store.loadSnapshot(table);
        } catch (IllegalStateException | SecurityException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance selected incarnation is unavailable", failure);
        }
        if (!LanceRetainedSnapshotToken.from(accepted.reference()).readIdentity().equals(selected.sourceIdentity())
                || !table.tableIdentity().equals(accepted.table().tableIdentity())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance planner selection differs from the accepted publication");
        }
        return describe(accepted, policyFingerprint);
    }

    private static SourceSnapshotRef describe(LanceCatalogStore.Snapshot snapshot, String policyFingerprint) {
        return new SourceSnapshotRef(CONNECTOR_ID, LanceRetainedSnapshotToken.from(snapshot.reference()).value(),
                schemaFingerprint(snapshot.table()), policyFingerprint, Instant.now(), true);
    }

    @Override
    public PinnedSource pin(SourceRef source, String tenant, SourceSnapshotRef expected, String pinOwner) {
        requireSource(source);
        requireText(tenant, "tenant");
        requireText(pinOwner, "pinOwner");
        requireExpected(expected);
        if (!expected.pinnable()) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Lance snapshot is not pinnable");
        }
        var identity = proof(expected);
        try {
            var retained = store.retentionAuthority().pinRetainedSnapshot(
                    key(source, tenant), identity, owner(pinOwner));
            if (!identity.equals(SourceRetentionIdentity.from(retained.reference()))) {
                throw new IllegalStateException("Retained Lance authority returned another accepted membership");
            }
        } catch (UnsupportedOperationException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Lance exact retained ownership is unsupported", failure);
        } catch (IllegalStateException | SecurityException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance exact retained publication is unavailable", failure);
        }
        return new PinnedSource(tenant, source, expected, pinOwner);
    }

    @Override
    public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode) {
        SourceRef source = from == null ? null : from.source();
        requireSource(source);
        throw unsupported(source, mode);
    }

    @Override
    public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
        SourceRef source = plan == null ? null : plan.source();
        ChangeSetMode mode = plan == null ? null : plan.mode();
        requireSource(source);
        throw unsupported(source, mode);
    }

    @Override
    public void unpin(PinnedSource pinned) {
        if (pinned == null) {
            throw new IllegalArgumentException("pinned must not be null");
        }
        requireSource(pinned.source());
        // Historical numeric records predate this exact-owner contract and never acquired a physical hold.
        // Their sweep is explicitly legacy-only; they cannot acquire or resolve a hold on a replacement table.
        if (LanceRetainedSnapshotToken.legacyNumeric(pinned.snapshot().snapshotToken())) return;
        var identity = proof(pinned.snapshot());
        try {
            store.retentionAuthority().unpinRetainedSnapshot(key(pinned.source(), pinned.tenant()), identity,
                    owner(pinned.pinOwner()));
        } catch (IllegalStateException | SecurityException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance retained owner release is unconfirmed", failure);
        }
    }

    private static SourceTableKey key(SourceRef source, String tenant) {
        return new SourceTableKey(tenant, new SchemaTableName(source.schema(), source.table()));
    }

    private static SnapshotPinOwner owner(String pinOwner) {
        return new SnapshotPinOwner("materialization-attempt:" + Sha256Digests.sha256Hex(pinOwner), 0, "source-v1");
    }

    private static SourceRetentionIdentity proof(SourceSnapshotRef expected) {
        var token = token(expected.snapshotToken());
        String schema = expected.schemaFingerprint();
        if (!schema.startsWith(SCHEMA_PREFIX)
                || !Sha256Digests.isSha256Hex(schema.substring(SCHEMA_PREFIX.length()))) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                    "Lance retained snapshot requires its exact schema fingerprint");
        }
        return token.proof(schema.substring(SCHEMA_PREFIX.length()));
    }

    private static LanceRetainedSnapshotToken token(String value) {
        try {
            return LanceRetainedSnapshotToken.parse(value);
        } catch (IllegalArgumentException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance snapshot lacks an exact accepted-publication token", failure);
        }
    }

    private LanceCatalogStore.Snapshot loadExact(SourceRef source, String tenant, long version) {
        var table = new SchemaTableName(source.schema(), source.table());
        LanceTableHandle current;
        try {
            current = store.load(catalogName, tenant, table);
        } catch (RuntimeException failure) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Lance source " + source.canonicalName() + " is not readable", failure);
        }
        if (current == null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SOURCE_UNAVAILABLE,
                    "Lance source " + source.canonicalName() + " does not exist");
        }
        if (version > current.version()) {
            throw unavailable(source, version);
        }
        try {
            return store.loadSnapshot((LanceTableHandle) current.withTimeTravelSnapshot(Long.toString(version)));
        } catch (IllegalStateException failure) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Lance snapshot " + version + " of " + source.canonicalName()
                            + " is no longer available", failure);
        }
    }

    private static long parseVersion(String token, SourceRef source) {
        requireText(token, "snapshotToken");
        long version;
        try {
            version = Long.parseLong(token);
        } catch (NumberFormatException invalid) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Invalid Lance snapshot token for " + source.canonicalName()
                            + ": " + token, invalid);
        }
        if (version <= 0 || !Long.toString(version).equals(token)) {
            throw unavailable(source, version);
        }
        return version;
    }

    private static MaterializationSourceException unavailable(SourceRef source, long version) {
        return new MaterializationSourceException(
                MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                "Lance source " + source.canonicalName() + " has no accepted snapshot at version "
                        + version);
    }

    private static MaterializationSourceException unsupported(SourceRef source, ChangeSetMode mode) {
        return new MaterializationSourceException(
                MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                "Lance source " + (source == null ? "<unknown>" : source.canonicalName())
                        + " does not support change-set mode " + mode);
    }

    private void requireSource(SourceRef source) {
        if (source == null) {
            throw new IllegalArgumentException("source must not be null");
        }
        if (!CONNECTOR_ID.equals(source.connectorId())) {
            throw new IllegalArgumentException(
                    "Source connector " + source.connectorId() + " is not Lance");
        }
        if (!catalogName.equals(source.catalog())) {
            throw new IllegalArgumentException(
                    "Source catalog " + source.catalog() + " is not " + catalogName);
        }
    }

    private static void requireExpected(SourceSnapshotRef expected) {
        if (expected == null) {
            throw new IllegalArgumentException("expected snapshot must not be null");
        }
        if (!CONNECTOR_ID.equals(expected.connectorId())) {
            throw new IllegalArgumentException(
                    "Expected snapshot connector " + expected.connectorId() + " is not Lance");
        }
    }

    private static String schemaFingerprint(LanceTableHandle table) {
        return SCHEMA_PREFIX + HexFormat.of().formatHex(table.schemaFence());
    }
}
