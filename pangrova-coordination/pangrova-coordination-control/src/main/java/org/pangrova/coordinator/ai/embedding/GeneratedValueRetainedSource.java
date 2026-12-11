package org.pangrova.coordinator.ai.embedding;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

/** Exact generated source read and physical hold through the original retained connector SPI. */
@Internal
public final class GeneratedValueRetainedSource {
    private GeneratedValueRetainedSource() {}

    /** Selects exactly the original source version or its positively proven empty declaration. */
    public static ConnectorReadSelection select(QualifiedTableName table, String snapshot,
            ConnectorSession session, ConnectorMetadata metadata) {
        var name = new SchemaTableName(table.schema(), table.table());
        var current = metadata.getPhysicalTableHandle(session, name);
        if (current == null) throw new IllegalStateException("Generated source table is unavailable");
        boolean empty = GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(snapshot);
        var handle = empty ? current : current.withTimeTravelSnapshot(snapshot);
        if (!empty && handle == current) throw new IllegalStateException("Generated source lacks an exact selection");
        var selected = metadata.bindRead(session, handle);
        boolean exact = empty ? selected.state() == ReadSnapshotState.EMPTY
                : selected.state() == ReadSnapshotState.SNAPSHOT
                        && snapshot.equals(Long.toString(selected.snapshotId().orElseThrow()));
        if (!exact || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || !name.equals(selected.declaration().metadata().table())
                || selected.handle().incrementalRange().isPresent()
                || selected.schemaIdentity().isEmpty() || selected.physicalOwner().isEmpty()) {
            throw new IllegalStateException("Generated source lacks its fixed exact physical declaration");
        }
        metadata.validateReadBinding(session, selected);
        return selected;
    }

    static GeneratedValueSnapshotPin.Source source(WriteCommitEntry write, RetainedCatalogDeployment deployment,
            ConnectorReadSelection selection) {
        var table = selection.schemaIdentity().orElseThrow().tableIdentity();
        var owner = selection.physicalOwner().orElseThrow().identity();
        return new GeneratedValueSnapshotPin.Source(write.queryId(), write.commitFingerprint(),
                deployment.fingerprint(), table.format(), table.formatTableUuid(), table.location(),
                table.schemaFingerprint(), selection.sourceIdentity(), owner);
    }

    /** Compares the complete selected physical source with its original generation evidence. */
    public static boolean matches(GeneratedValueSnapshotPin.Source expected, RetainedCatalogDeployment deployment,
            ConnectorReadSelection selected) {
        var table = selected.schemaIdentity().orElseThrow().tableIdentity();
        var observed = new GeneratedValueSnapshotPin.Source(expected.queryId(), expected.commitFingerprint(),
                deployment.fingerprint(), table.format(), table.formatTableUuid(), table.location(),
                table.schemaFingerprint(), selected.sourceIdentity(),
                selected.physicalOwner().orElseThrow().identity());
        return expected.samePhysicalSource(observed);
    }

    static void acquire(QualifiedTableName table, ConnectorSession session, ConnectorMetadata metadata,
            GeneratedValueSnapshotPin.Reservation request, RetainedCatalogDeployment deployment) {
        var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow(() ->
                new IllegalStateException("Generated source lacks its original retained snapshot provider"));
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(request.ownerDigest());
        provider.pinRetainedSnapshot(table.catalog(), table.schema(), table.table(),
                request.sourceSnapshot(), owner, identity(request.source()));
        deployment.verifyCurrent();
        validate(table, session, metadata, request, deployment);
    }

    /** Independently validates the exact retained provider owner and selected physical read. */
    public static void validate(QualifiedTableName table, ConnectorSession session, ConnectorMetadata metadata,
            GeneratedValueSnapshotPin.Reservation request, RetainedCatalogDeployment deployment) {
        var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow(() ->
                new IllegalStateException("Generated source lacks its original retained snapshot provider"));
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(request.ownerDigest());
        provider.validateRetainedSnapshot(table.catalog(), table.schema(), table.table(),
                request.sourceSnapshot(), owner, identity(request.source()));
        var selected = select(table, request.sourceSnapshot(), session, metadata);
        if (!matches(request.source(), deployment, selected)) {
            throw new IllegalStateException("Generated source differs from its original retained physical identity");
        }
        deployment.verifyCurrent();
    }

    private static TableIdentity identity(GeneratedValueSnapshotPin.Source source) {
        return new TableIdentity(source.format(), source.tableUuid(), source.location(), source.schemaFingerprint());
    }
}
