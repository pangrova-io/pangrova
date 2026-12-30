package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.server.bootstrap.IcebergMembershipArchiveReader;

import java.io.IOException;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Coordinator-only repeat of original SELECT/MRD authorization around the immutable, shared proof
 * reader.
 */
record MetaIcebergNativeMembership(IcebergMembershipArchiveReader archive) {
    MetaIcebergNativeMembership(
            ObjectLocation proofRoot, ObjectStoreAccessorProvider proofReader, long byteBudget) {
        this(new IcebergMembershipArchiveReader(proofRoot, proofReader, byteBudget));
    }

    Optional<Receipt> find(
            Input input, String selectedUri, Supplier<Input> reselect, MetaCallDeadline workflow)
            throws IOException {
        var evidence = input.nativeEvidence().orElseThrow(MetaIcebergNativeMembership::denied);
        return archive.find(
                evidence,
                selectedUri,
                () -> requireSameCut(input, reselect.get(), workflow),
                workflow);
    }

    private static void requireSameCut(Input original, Input current, MetaCallDeadline workflow) {
        workflow.limit(original.expiresAt());
        workflow.limit(current.expiresAt());
        if (!original.uuid().equals(current.uuid())
                || !original.table().equals(current.table())
                || !original.snapshot().equals(current.snapshot())
                || original.snapshot().snapshotId() < 1
                || !original.metadata().equals(current.metadata())
                || !original.metadataSha256().equals(current.metadataSha256())
                || original.tagRevision() != current.tagRevision()
                || !original.columns().equals(current.columns())
                || current.columns().isEmpty()
                || current.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())
                || original.rowFilter().isPresent()
                || current.rowFilter().isPresent()
                || original.membershipSha256().isEmpty()
                || !original.membershipSha256().equals(current.membershipSha256())
                || original.nativeEvidence().isEmpty()
                || current.nativeEvidence().isEmpty()
                || !original.nativeEvidence()
                        .get()
                        .exactRevision()
                        .equals(current.nativeEvidence().get().exactRevision())
                || !original.nativeEvidence()
                        .get()
                        .namespace()
                        .equals(current.nativeEvidence().get().namespace())
                || !Sha256Digests.equalSha256(
                        original.nativeEvidence().get().originalObjectSha256(),
                        current.nativeEvidence().get().originalObjectSha256())) throw denied();
        workflow.requireLive();
    }

    private static SecurityException denied() {
        return new SecurityException(
                "Iceberg native membership is not covered by this exact snapshot and proof"
                    + " namespace");
    }
}
