package org.pangrova.testfixtures.iceberg;

import org.pangrova.connector.api.metadata.ExternalIcebergReadClosure;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Observation;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/** Connector tests: packages the already measured full roster, without signing or registering it. */
public final class ExternalIcebergInventoryFixture {
    private ExternalIcebergInventoryFixture() {}

    public static byte[] encodeObserved(SourceCatalogDeployment deployment, SourceTableKey key, String registrationId,
            Selection selection, Observation observation, long sequence, List<MetadataReceipt> measured)
            throws IOException {
        selection.requireObservation(observation);
        if (!Long.toString(selection.version()).equals(observation.versionIdentity())
                || !measured.containsAll(observation.receipts())) {
            throw new IllegalArgumentException("Fixture observed a different official Iceberg metadata revision");
        }
        var identity = new ExternalIcebergReadClosure.Identity(deployment, key.tenant(), key.table().schema(),
                key.table().table(), registrationId, observation.tableRoot(),
                UUID.fromString(observation.tableIdentity().orElseThrow()), observation.version(), sequence,
                selection.metadataUri(), observation.schemaSha256(), selection.scopeSha256());
        return ExternalIcebergReadClosure.encode(identity, measured);
    }

    public static List<MetadataReceipt> verifiedMembers(byte[] document, String expectedDigest) throws IOException {
        return ExternalIcebergReadClosure.authenticate(document, expectedDigest).body().members();
    }
}
