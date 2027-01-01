package org.pangrova.coordinator.materialization;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorWriteMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.write.InitialWriteIdentity;
import org.pangrova.connector.api.write.PreparedTableCreate;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import java.util.Objects;

/** A known original SDK CREATE, not permission to perform it. A name lookup cannot reconstruct this witness. */
final class CreatedMaterializationTarget {
    private final QualifiedTableName name;
    private final CatalogDeploymentIdentity deployment;
    private final String fingerprint;
    private final InitialWriteIdentity identity;

    private CreatedMaterializationTarget(QualifiedTableName name, CatalogDeploymentIdentity deployment,
            String fingerprint, InitialWriteIdentity identity) {
        this.name = name;
        this.deployment = deployment;
        this.fingerprint = fingerprint;
        this.identity = identity;
    }

    /** Called only by the owner of the already-entered original CREATE. No retry on any exception. */
    static CreatedMaterializationTarget commitOriginal(QualifiedTableName name, CatalogDeploymentIdentity issued,
            CatalogDeploymentIdentity current, String fingerprint, PreparedTableCreate original) {
        if (!Objects.requireNonNull(issued).equals(current) || !name.catalog().equals(issued.catalogName())) {
            throw MaterializationException.fenceRejected("Materialization CREATE deployment changed");
        }
        Sha256Digests.requireSha256(fingerprint, "catalog deployment fingerprint");
        if (original == null) throw unavailable();
        var expected = original.initialWriteIdentity().orElseThrow(CreatedMaterializationTarget::unavailable);
        var staged = original.output();
        requireTarget(name, staged);
        var known = original.commit();
        if (!staged.equals(known)) {
            throw MaterializationException.evidenceMismatch(
                    "CREATE result differs from original staged output");
        }
        return new CreatedMaterializationTarget(name, issued, fingerprint, expected);
    }

    ConnectorOutputTableHandle allocate(CatalogDeploymentIdentity current, String currentFingerprint,
            ConnectorWriteMetadata provider, ConnectorSession session, ConnectorTableHandle table) {
        if (!deployment.equals(current) || !Sha256Digests.equalSha256(fingerprint, currentFingerprint)) {
            throw MaterializationException.fenceRejected("Protected INSERT catalog deployment changed");
        }
        var handle = provider.beginInitialInsert(session, table, identity);
        requireTarget(name, handle);
        return handle;
    }

    private static void requireTarget(QualifiedTableName name, ConnectorOutputTableHandle handle) {
        var table = new SchemaTableName(name.schema(), name.table());
        if (handle == null || handle.targetTable().filter(table::equals).isEmpty()) throw unavailable();
    }

    private static MaterializationException unavailable() {
        return MaterializationException.fenceRejected("Materialization requires its original empty SDK allocation");
    }
}
