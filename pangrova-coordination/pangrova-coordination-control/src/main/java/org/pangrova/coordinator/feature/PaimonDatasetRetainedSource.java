package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.enums.ConnectorFormat;
import java.util.UUID;
import java.util.function.BiFunction;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Reference;

/**
 * Restores an enrolled Paimon Dataset member by its original publication and durable owner.
 * Dataset read leases and query dispatch have independent admission checks.
 */
@Internal
public final class PaimonDatasetRetainedSource {
    private PaimonDatasetRetainedSource() {}

    /**
     * The existing lifecycle supplies the confirmed stored member and version.
     * The borrowed publication authority must independently validate its current owner.
     */
    public static PaimonRetainedPublication restore(Version version, SourceHoldStatus member, CatalogRegistry catalogs,
            BiFunction<Reference, SnapshotPinOwner, PaimonRetainedPublication> publications) {
        return restore(version, member, catalogs, publications, 1);
    }

    /** Materialized access is confined to the complete confirmed source-vector caller. */
    static PaimonRetainedPublication restore(Version version, SourceHoldStatus member, CatalogRegistry catalogs,
            BiFunction<Reference, SnapshotPinOwner, PaimonRetainedPublication> publications, int memberCount) {
        var definition = version.definition();
        var hold = member.hold();
        boolean materialized = definition.retainedMaterializedVector(memberCount);
        requireConfirmed(version, member, materialized);
        DatasetRetainedSourceAuthority.requireOwner(definition, hold);
        if (definition.source().id().equals(hold.source().id())
                && !definition.sourceCatalogSha256().equals(hold.catalogSha256())) {
            throw new IllegalStateException("Dataset primary source differs from its admitted catalog");
        }

        var name = TrainingDatasetSourceRetention.name(hold.source());
        var tenant = definition.key().id().tenantId();
        var catalog = (materialized
                ? RetainedCatalogDeployment.open(catalogs, name.catalog(), tenant)
                : RetainedCatalogDeployment.openPaimonMetadata(catalogs, name.catalog(), tenant))
                .requireExpected(hold.catalogSha256());
        if (materialized) TrainingDatasetSourceRetention.requireServingPaimon(catalog);
        var descriptor = catalog.descriptor();
        if (!ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())) {
            throw new IllegalStateException("Dataset source requires its exact Paimon catalog");
        }
        long snapshot = Long.parseLong(hold.source().snapshot());
        var tableId = UUID.fromString(hold.source().uuid());
        if (!Long.toString(snapshot).equals(hold.source().snapshot())
                || !tableId.toString().equals(hold.source().uuid())) {
            throw new IllegalStateException("Dataset source identity is not canonical");
        }
        var reference = Reference.fromReadIdentity(
                new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision()),
                tenant, tableId, name.schema(), name.table(), hold.source().location(),
                hold.source().schemaFingerprint(),
                snapshot, hold.readIdentity());
        var owner = SnapshotPinOwner.fromId(hold.owner());
        if (!owner.id().equals(hold.owner())) {
            throw new IllegalStateException("Dataset source owner is not canonical");
        }
        var restored = publications.apply(reference, owner);
        if (!reference.equals(restored.reference())) {
            throw new IllegalStateException("Retained Paimon publication differs from the Dataset member");
        }
        catalog.verifyCurrent();
        return restored;
    }
    private static void requireConfirmed(Version version, SourceHoldStatus member, boolean materialized) {
        var definition = version.definition();
        var hold = member.hold();
        if ((!materialized && definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT)
                || !ConnectorFormat.PAIMON.formatName().equals(hold.source().format())
                || (version.state() != TrainingDatasetState.PUBLISHING
                    && version.state() != TrainingDatasetState.PUBLISHED)
                || version.pinState() != TrainingDatasetPinState.PINNED
                    || member.state() != TrainingDatasetPinState.PINNED
                || version.intent().isEmpty()) {
            throw new IllegalStateException("Paimon Dataset reference requires confirmed retained source authority");
        }
    }
}
