package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.IcebergInitialWriteSeed;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.metastore.client.IcebergNativeMembershipEvidence;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.LoadTable;
import org.pangrova.metastore.client.RetainedIcebergOriginalRead;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.MetaSelectedIcebergCatalog.Cut;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Function;

/** Reconstruct the SDK view only from the admitted SELECT and its original version receipts. */
record MetaIcebergServingReads(SecretResolver secrets, Optional<MetaIcebergNativeMembership> proofReader,
        Function<String, QueryStateMachine> states) {
    QueryStateMachine requireOwner(ConnectorQueryAuthority query, String tenant, String principal) {
        return MetaServingNames.requireOwner(states, query, tenant, principal);
    }

    Optional<RetainedIcebergSnapshot> snapshot(Cut cut, SourceTableKey key, OptionalLong version) {
        var target = target(cut, key);
        var current = head(cut, target);
        if (current.isEmpty()) {
            // Only an authorized absent table or a verified CREATE without a snapshot is empty.
            // A denied positive read alone is never proof of absence.
            if (version.isPresent()) throw denied();
            initial(cut, key, false);
            return Optional.empty();
        }
        var input = current.orElseThrow();
        var snapshot = input.snapshot().snapshotId();
        var table = new QualifiedTableName(target.catalog(), target.schema(), target.table());
        var selected = new MetaIcebergPlanningRead(cut.projection(), secrets)
                .declaration(table, cut.catalog(), cut.access(), input);
        long sequence = MetaIcebergOriginals.decoder().snapshotSequence(selected.selection());
        var confirmed = exact(cut, target, input);
        if (version.isPresent() && version.getAsLong() != snapshot) {
            if (confirmed.nativeEvidence().isEmpty()) throw denied();
            long wanted = version.getAsLong();
            long previous = MetaIcebergOriginals.decoder().ancestorSequence(input.uuid(), input.table().location(),
                    snapshot, wanted, selected.original());
            return Optional.of(historical(cut, key, target, confirmed, wanted, previous));
        }
        var members = confirmed.signedRosterSha256().isPresent()
                ? MetaIcebergMembers.signed(confirmed)
                : archived(cut, target, confirmed.nativeEvidence().orElseThrow(MetaIcebergServingReads::denied),
                        sequence, () -> MetaIcebergNativeMembership.requireSameCut(confirmed,
                                exact(cut, target, confirmed), cut.access().workflow()));
        return Optional.of(new RetainedIcebergSnapshot(cut.declaration(), key, input.uuid(), input.table().location(),
                input.table().metadataLocation(), snapshot, sequence, members.digest(),
                members.exact(input.table().location(), input.table().metadataLocation(),
                        input.metadata(), input.metadataSha256())));
    }

    private RetainedIcebergSnapshot historical(Cut cut, SourceTableKey key, Target target, Input current,
            long snapshot, long sequence) {
        long head = Math.addExact(sequence, 1);
        var original = retained(cut, key, current.uuid(), head, snapshot);
        if (!current.table().location().equals(original.tableRoot()) || original.sequence() != sequence) throw denied();
        var proof = original.nativeEvidence().orElseThrow(MetaIcebergServingReads::denied);
        var receipt = new MetadataReceipt(original.metadataUri(), original.metadata(), original.metadataSha256());
        var metadata = MetaIcebergOriginals.open(cut.declaration().properties(), secrets, cut.access(),
                original.tableRoot(), receipt).primary();
        var fields = current.columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        var decoder = MetaIcebergOriginals.decoder();
        var bound = decoder.bind(key.table(), current.uuid(), original.tableRoot(), snapshot, fields, metadata);
        if (decoder.snapshotSequence(bound) != sequence) throw denied();
        var closure = archived(cut, target, proof, sequence, () -> {
            var confirmed = retained(cut, key, current.uuid(), head, snapshot);
            if (!confirmed.projection().equals(original.projection())) throw denied();
        });
        return new RetainedIcebergSnapshot(cut.declaration(), key, current.uuid(), original.tableRoot(),
                original.metadataUri(), snapshot, sequence, closure.digest(), closure.exact(original.tableRoot(),
                        original.metadataUri(), original.metadata(), original.metadataSha256()));
    }

    private static RetainedIcebergOriginalRead retained(Cut cut, SourceTableKey key, UUID uuid,
            long head, long snapshot) {
        var access = cut.access();
        var catalog = cut.catalog();
        return access.runtime().managedIcebergCatalogAuthority().retainedOriginal(key.tenant(), access.principal(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), key.table().schema(), key.table().table(),
                uuid, head, snapshot, access.revision(), access.deadline(), access.workflow());
    }

    private MetaIcebergMembers archived(Cut cut, Target target, IcebergNativeMembershipEvidence proof,
            long sequence, Runnable recheck) {
        var reader = proofReader.orElseThrow(() ->
                new CatalogBackendException("Managed Iceberg proof reader is unavailable"));
        var access = cut.access();
        try {
            var members = reader.archive().original(proof, sequence, () -> {
                requireOwner(cut.query(), target.tenant(), target.principal());
                recheck.run();
            }, access.workflow());
            return new MetaIcebergMembers(proof.originalMembershipDigest(), members);
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot authenticate managed Iceberg snapshot members", failure);
        }
    }

    private static Target target(Cut cut, SourceTableKey key) {
        var access = cut.access();
        var catalog = cut.catalog();
        return new Target(key.tenant(), access.principal(), access.revision(), catalog.name(),
                catalog.incarnationId(), catalog.revision(), key.table().schema(), key.table().table());
    }

    private static Optional<Input> head(Cut cut, Target target) {
        var access = cut.access();
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().read(target, Optional.empty(),
                Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        if (result instanceof IcebergInputReader.Unavailable unavailable) {
            if (unavailable.reason() == SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) return Optional.empty();
            throw new CatalogBackendException("Managed Iceberg selection unavailable: " + unavailable.reason());
        }
        var input = (Input) result;
        requireUnrestricted(input);
        return Optional.of(input);
    }

    static void requireUnrestricted(Input input) {
        // A retained SDK file view cannot enforce SQL row filters, masks or projection rights.
        if (input.columns().isEmpty() || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())
                || input.snapshot().writePolicy().isPresent()) throw denied();
    }

    private static Input exact(Cut cut, Target target, Input original) {
        return exact(cut.access(), target, original, cut.access().deadline());
    }

    /** Qualify a name-based observation for reopening its original objects under the same read authority. */
    static Input exact(CoordinatorMetaCatalogAuthority.Access access, Target target, Input original,
            java.time.Instant deadline) {
        requireUnrestricted(original);
        access.workflow().limit(original.expiresAt());
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                Optional.of(original.uuid()), Optional.of(original.snapshot()), Optional.empty(),
                deadline, access.workflow());
        return requireSameSelection(original, result);
    }

    static Input requireSameSelection(Input original, IcebergInputReader.Result result) {
        if (!(result instanceof Input exact) || !exact.uuid().equals(original.uuid())
                || exact.membershipSha256().isPresent() && exact.nativeEvidence().isEmpty()
                || !exact.table().equals(original.table()) || !exact.snapshot().equals(original.snapshot())
                || !exact.metadata().equals(original.metadata()) || !exact.metadataSha256().equals(original.metadataSha256())
                || !exact.membershipSha256().equals(original.membershipSha256())
                || !exact.signedRosterSha256().equals(original.signedRosterSha256())
                || !exact.members().equals(original.members()) || exact.tagRevision() != original.tagRevision()
                || !exact.columns().equals(original.columns())) throw denied();
        requireUnrestricted(exact);
        return exact;
    }

    Optional<IcebergInitialWriteSeed> initial(Cut cut, SourceTableKey key, boolean retained) {
        var table = cut.point(new LoadTable(key.table().schema(), key.table().table()));
        if (!table.present()) {
            if (retained) throw denied();
            return Optional.empty();
        }
        var current = table.tables().get(0);
        // A failed positive read of a non-empty table must never become a missing table.
        if (!retained && current.headRevision() != 1) throw denied();
        var uuid = UUID.fromString(current.tableUuid());
        var original = retained(cut, key, uuid, 1, -1);
        if (!current.location().equals(original.tableRoot()) || original.nativeEvidence().isPresent()
                || !retained && !current.metadataLocation().equals(original.metadataUri())) throw denied();
        var scope = new CatalogObjectMembership.Scope(original.metadata().scopeSha256(), original.tableRoot());
        var receipt = new CatalogObjectMembership.ExactReceipt(original.metadataUri(), original.metadata(),
                original.metadataSha256()).toMembershipReceipt(scope);
        var membership = CatalogObjectMembership.retained(scope, List.of(receipt).iterator());
        return Optional.of(new IcebergInitialWriteSeed(cut.declaration(), key, uuid, original.tableRoot(),
                receipt.uri(), new RetainedIcebergSnapshot.Member(original.metadata(), receipt.sha256()),
                membership.digest(scope)));
    }

    private static SecurityException denied() {
        return new SecurityException("Iceberg SDK access requires the original authorized query and exact snapshot");
    }
}
