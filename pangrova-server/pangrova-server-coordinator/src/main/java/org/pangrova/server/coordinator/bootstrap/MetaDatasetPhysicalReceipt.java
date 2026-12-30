package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetPhysicalBundle.Root;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.metastore.api.ImmutableRootRef.DatasetOwner;
import org.pangrova.metastore.api.ImmutableRootRef.DatasetVersion;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.RootType;
import org.pangrova.metastore.api.ImmutableRootRef.ScopeId;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Only a checked, acknowledged original may become visible. STARTED is never treated as a retriable PUT. */
record MetaDatasetPhysicalReceipt(State state, UUID upload, String path, ExactObjectRevision.Target target,
        Root root, ExactObjectRevision original, boolean vector) {
    enum State { STARTED, ACKNOWLEDGED, SEALED }

    MetaDatasetPhysicalReceipt {
        Objects.requireNonNull(state);
        Objects.requireNonNull(upload);
        Objects.requireNonNull(target);
        Objects.requireNonNull(root);
        if (path == null || !path.endsWith("/" + upload + ".bundle") || target.sizeBytes() != root.bytes()
                || (state == State.STARTED) != (original == null)
                || original != null && (original.provider() != target.provider()
                    || !original.scopeSha256().equals(target.scopeSha256())
                    || !original.objectKey().equals(target.objectKey()) || original.sizeBytes() != root.bytes())) {
            throw new IllegalArgumentException("Invalid original Dataset physical reservation");
        }
    }

    MetaDatasetPhysicalReceipt acknowledge(ExactObjectRevision revision) {
        if (state != State.STARTED) throw new IllegalStateException("Dataset upload already acknowledged");
        return new MetaDatasetPhysicalReceipt(State.ACKNOWLEDGED, upload, path, target, root, revision, vector);
    }

    MetaDatasetPhysicalReceipt seal() {
        if (state != State.ACKNOWLEDGED) throw new IllegalStateException("Unacknowledged Dataset upload");
        return new MetaDatasetPhysicalReceipt(State.SEALED, upload, path, target, root, original, vector);
    }

    ImmutableRootRef committed(Key key) {
        if (state != State.SEALED) throw new IllegalStateException("Physical Dataset root is not sealed");
        var id = key.id();
        var owner = new DatasetOwner(new ScopeId(ImmutableRootRef.SOURCE_PUBLICATION_SCOPE.getBytes(StandardCharsets.US_ASCII)),
                new DatasetVersion(id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), key.version()));
        return new ImmutableRootRef(RootType.DATASET_PHYSICAL_DIRECTORY, owner,
                ImmutableRootRef.WRITER_SCHEMA_VERSION, ImmutableRootRef.FORMAT_VERSION, root.header().planSha256(),
                new ObjectRef(original, root.checksum()), root.header().memberCount(), 0,
                root.header().logicalManifestSha256(), Optional.empty());
    }
}
