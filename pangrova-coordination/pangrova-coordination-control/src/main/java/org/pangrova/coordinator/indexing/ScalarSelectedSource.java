package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;

/** Exact connector selection and its independently validated physical owner, captured before a scalar build. */
public final class ScalarSelectedSource {
    private final ConnectorReadSelection selection;
    private final PhysicalSourceOwner physicalOwner;

    private ScalarSelectedSource(ConnectorReadSelection selection, PhysicalSourceOwner physicalOwner) {
        this.selection = selection;
        this.physicalOwner = java.util.Objects.requireNonNull(physicalOwner, "physicalOwner");
    }

    /** Captures the actual selected owner before any scalar artifact is built. */
    public static ScalarSelectedSource capture(IndexDescriptor descriptor, ConnectorAccessorResolver accessors,
            ConnectorReadSelection source) {
        if (descriptor.indexType().requiresNativeArtifact()) {
            throw new IllegalArgumentException("Native artifacts require durable Native publication");
        }
        String snapshot = source.snapshotId().isPresent()
                ? Long.toString(source.snapshotId().orElseThrow()) : "";
        if ((source.state() != ReadSnapshotState.SNAPSHOT && source.state() != ReadSnapshotState.EMPTY)
                || !snapshot.equals(descriptor.buildSnapshotId())
                || source.handle().incrementalRange().isPresent()
                || !source.declaration().metadata().table().schema().equals(descriptor.schemaName())
                || !source.declaration().metadata().table().table().equals(descriptor.tableName())
                || !source.schemaIdentity().map(schema -> IndexSchemaFingerprint.of(
                        descriptor.columnNames(), schema.fields()).equals(descriptor.sourceSchemaFingerprint()))
                        .orElse(false)) {
            throw new IllegalArgumentException("Scalar publication differs from its exact selected source");
        }
        var owner = accessors.validateSelectedSourceOwner(descriptor.catalogName(), source)
                .orElseThrow(() -> new IllegalStateException(
                        "Connector cannot prove the selected scalar source owner"));
        if (source.state() == ReadSnapshotState.EMPTY && !source.sourceIdentity().equals(owner.identity())) {
            throw new IllegalStateException("Selected logical empty source differs from its physical owner");
        }
        return new ScalarSelectedSource(source, owner);
    }

    public ConnectorReadSelection selection() {
        return selection;
    }

    public PhysicalSourceOwner physicalOwner() {
        return physicalOwner;
    }

    /** The actual selected immutable source and owner still agree at publication. */
    public void requireCurrent(IndexDescriptor descriptor, ConnectorAccessorResolver accessors) {
        var observed = capture(descriptor, accessors, accessors.selectScalarSource(descriptor));
        if (selection.state() != observed.selection.state()
                || !selection.snapshotId().equals(observed.selection.snapshotId())
                || !selection.sourceIdentity().equals(observed.selection.sourceIdentity())
                || !selection.schemaIdentity().equals(observed.selection.schemaIdentity())
                || !physicalOwner.equals(observed.physicalOwner)) {
            throw new GenerationSourceUnqualifiedException("Selected scalar source owner changed during build");
        }
    }
}
