package org.pangrova.connector.paimon;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.function.Function;

/** Only original manifest metadata, with no data or changelog reader or split authority. */
final class PaimonLookupMorStatistics {
    private PaimonLookupMorStatistics() {}

    static TableStatistics inspect(ConnectorSession session, PaimonServingCatalog host,
            PaimonServingCatalog.Selected selected, ConnectorReadSelection binding, SnapshotPinOwner owner,
            Map<String, String> config, Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            Runnable checkpoint) {
        checkpoint.run();
        var publication = selected.publication();
        var root = publication.root();
        var accepted = host.acceptedRequest(session, publication, owner);
        if (!publication.equals(accepted.accepted())) {
            throw new IllegalStateException("LOOKUP metadata differs from the selected publication");
        }
        var location = PaimonObjectStoreCatalog.retainedRoute(config, root.scope().tableRoot());
        if (location.profile().type() != StorageType.S3 && !(location.profile().type() == StorageType.OSS
                && host.supportsOssLogicalRead(new PaimonOssLogicalReadSource(
                        PaimonRetainedNativeSplit.catalog(root, selected.declaration()), root.tenant(),
                        root.scope().tableRoot(), root.scope().namespaceId())))) {
            throw new IllegalArgumentException("LOOKUP metadata requires a qualified original storage reader");
        }
        var members = publication.sdkMembers(
                start -> host.members(session, publication, owner, start, PaimonRetainedFileRead.MAX_BATCH), checkpoint);
        host.validate(session, publication, owner);
        try (var input = PaimonCatalogAppendSession.openOrderedAccepted(
                accepted, members, location, () -> providers.apply(location.profile()), checkpoint)) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), root.schemaFingerprint(),
                    snapshot, input.io(), PaimonManifestClosure.Budget.maximum());
            var verified = PaimonSnapshotCommitPolicy.verifyLookupMorOriginal(
                    input.head(), snapshot, bound, input.io(), publication, checkpoint);
            var stats = statistics(verified.selected(), checkpoint);
            var checked = PaimonRetainedReadSelection.from(publication, bound.table(), stats);
            if (!binding.sourceIdentity().equals(checked.sourceIdentity())
                    || !binding.schemaIdentity().equals(checked.schemaIdentity()) || members.hasNext()) {
                throw new IllegalStateException("LOOKUP metadata differs from the selected schema and membership");
            }
            host.validate(session, publication, owner);
            checkpoint.run();
            return stats;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot inspect the selected LOOKUP metadata", failure);
        }
    }

    static TableStatistics statistics(PaimonManifestClosure.LookupMorSelection selected, Runnable checkpoint) {
        var data = selected.data();
        long rows = 0;
        long bytes = 0;
        for (var bucket : data.buckets().values()) {
            checkpoint.run();
            var files = bucket.stream().map(file -> data.sdkFiles().get(file.uri())).toList();
            if (PaimonRetainedMergeScan.knownLookupRows(files) < 0) rows = -1;
            for (var member : bucket) {
                checkpoint.run();
                var file = data.sdkFiles().get(member.uri());
                bytes = Math.addExact(bytes, file.fileSize());
                rows = PaimonRetainedMowScan.addVisibleRows(rows, file, data.vectors().get(member.uri()));
            }
        }
        return new TableStatistics(rows, bytes);
    }
}
